# Execution log

Where building something disagreed with the design for it, written down at the moment it
happened. Nothing here is revised afterwards to agree with what was later settled, and
nothing here has been folded back into an RFC's own text.

Entries are appended, never revised. The decision rows in them are **proposals**: execution
never writes one into an RFC on its own authority. Once the author accepts a row it is
appended to that RFC's decision table citing the entry it came from, and the outcome — every
acceptance and every refusal — is recorded here in a dated table, because a refusal is
written down nowhere else. The RFC's prose still stands as designed; a row that overrides a
section says so, and the section is left alone.

## Classes

| Class | Test | Meaning |
|---|---|---|
| `discovery` | Could not have been known before code existed | Healthy — the RFC was right to be silent |
| `spec-gap` | Could have been known; the RFC was silent or at the wrong altitude | The design process missed something |
| `drift` | The RFC covered it and it was built otherwise anyway | **A defect** |
| `irreducible` | No amount of design settles it | Stop and spike |

---

# Unit 1 · Skills corpus integrity gates

Branch `feature/skills-corpus-integrity-gates`. RFC 0040 in full — §3.1 imports, §3.2
syntax, §3.3 structure and links, §3.4 published-link liveness, §3.5 package census, plus
the §4 wiring and the §6 execution order.

**Drift count: 0.** Seven entries, none of them `drift`: two `discovery`, five `spec-gap`.

RFC 0040 carries no graded decision table — it is prose-locked ("design locked, ready to
execute"). Every §2/§3 commitment was therefore read as `LOCKED` and every silence as an
unlisted gap, which is why several entries below have no row to cite.

## D-001 — The corpus has no unparseable block; the "one intentional fragment" is an extractor artifact

- **Touches:** RFC 0040 §3.2 and §6 step 1. Nothing in a decision table covers this — the
  RFC has none.
- **RFC said:** "126 blocks today; exactly one fails, and it is an intentional fragment",
  and §6 step 1 makes marking that fragment the *first* thing execution must do, before
  the gate can produce a green baseline.
- **Found:** 127 python blocks, **all of which parse**. The block that fails
  ([`forze-fastapi-interface/SKILL.md:92`](../skills/forze-fastapi-interface/SKILL.md))
  is a fence nested inside a list item. Its body carries the list's indentation, and
  `ast.parse` on the raw body raises `IndentationError` for that reason alone. CommonMark
  defines the opening fence's indentation as the amount stripped from each body line;
  dedenting accordingly, the block is ordinary, valid Python.
- **Because:** the measurement was taken with an extractor that did not dedent. The
  failure was the extractor's, and it reads exactly like a failure of the corpus — which
  is the shape a tolerated-failure list grows from, and the shape §2 exists to refuse.
- **Class:** `discovery`. Not `spec-gap`: no amount of reading the corpus reveals this,
  because the artifact only exists once something extracts blocks. Writing the correct
  extractor is what surfaced it.
- **Consequence:** §6 step 1 has nothing to do and is skipped. The fragment mechanism is
  built exactly as §3.2 specifies — including the rule that a marked block which parses
  is itself a failure — but **no block in the corpus is marked**, which is the only state
  consistent with that rule. The mechanism is now specification for a case that does not
  yet occur, which is what §3.2 said it was for ("the gate outlives the corpus it was
  measured on").
- **Proposed row (RFC 0040):** `ASSUMED` — fenced blocks are dedented by the opening
  fence's own indentation before parsing. An extractor that does not dedent reports every
  fence nested in a list item as a syntax failure, and that false positive is
  indistinguishable from the real thing it would hide.

## D-002 — Corrected baseline numbers: 127 blocks, 237 distinct imports, 64 published URLs

- **Touches:** RFC 0040 §1's measured-state table and §6 step 2, which asks execution to
  "confirm the expected green baseline (236/236 imports, 94/94 links, index parity)".
- **RFC said:** 126 python blocks, 236 distinct `forze*` import pairs, 94 unique published
  doc URLs, 55 cross-skill relative links.
- **Found:** **127** python blocks; **237** distinct import pairs across **302** import
  assertions; **64** unique published URLs (109 total occurrences); **203** links checked,
  of which 90 are relative.
  - The 237th import pair is precisely the one inside the block D-001 could not parse.
    Fixing the extractor did not change the corpus; it revealed one more claim in it.
  - 94 → 64 is a distinct-vs-occurrence difference; nothing in the corpus changed.
- **Because:** each number came from a different counting rule than the checker uses. The
  checker's rules are now written down in code and re-derived on every run, so this is the
  last time the two can drift apart silently.
- **Class:** `discovery`.
- **Consequence:** the green baseline §6 step 2 asks to confirm is
  `127/127 parsed · 302/302 resolved (237 distinct) · 0 skipped · 64/64 URLs live · index
  parity`, and that is what the gate now prints on every run. A reader comparing the RFC's
  table to the gate's output will see different numbers; this entry is why.
- **Proposed row (RFC 0040):** `ASSUMED` — §1's measured-state table is superseded by the
  checker's own output. Counts in prose go stale; the gate prints its denominators.

## D-003 — `forze-specs-infrastructure` had no `## Anti-patterns` section

- **Touches:** RFC 0040 §3.3 (required sections), §2 (no tolerated-failure file), and
  §Scope ("does not change any skill's prose").
- **RFC said:** all three, and they cannot all hold: the structure gate requires
  `## Anti-patterns`, one skill does not have it, a baseline is forbidden, and prose is
  out of scope.
- **Built:** a four-bullet `## Anti-patterns` section in
  [`forze-specs-infrastructure`](../skills/forze-specs-infrastructure/SKILL.md), scoped to
  mistakes an app team can make, per `AUTHORING.md`'s anti-patterns policy.
- **Because:** §2 removes the option of tolerating it and §3.3 removes the option of not
  checking it, so the corpus is what gives. §6 step 1 already establishes prose-edit-
  before-gate as this RFC's own answer to exactly this shape — the RFC anticipated the
  case, just not this instance of it.
- **Class:** `spec-gap`. Knowable before any code existed: §1's measured-state table
  counts blocks, imports, URLs and links, but never checks the property §3.3 would go on
  to require. The one structural claim the gate makes was the one thing not measured.
- **Consequence:** §Scope's "does not change any skill's prose" is now false as written.
  The gate opens green with zero tolerated failures, which was the point of landing it
  while the corpus is otherwise clean.
- **Proposed row (RFC 0040):** `ASSUMED` — the corpus is fixed to meet a gate, never the
  gate softened to meet the corpus. Where a check finds a pre-existing failure, the
  failure is repaired before the gate lands; the alternative is a baseline file by another
  name.

## D-004 — A skipped import is a failure by default, not a silent pass

- **Touches:** RFC 0040 §3.1, final paragraph.
- **RFC said:** the checker "still **prints any module it could not import** rather than
  passing over it, so an environment that silently loses an extra shows up as a visible
  skip instead of a shrinking denominator."
- **Built:** skips are printed *and* fail the run, with `--allow-skips` to accept a
  partial local install. Separately, an unimportable module is classified rather than
  uniformly skipped: a root that is **not in the wheel's package list** is a corpus defect
  and always fails, and a **missing `forze*` submodule of a root that imports fine** is a
  corpus defect too — only a third-party import failure inside a shipped package counts as
  environmental.
- **Because:** "visible" is a property of a green run's output, and nobody reads the output
  of a green run. The RFC's own words name the risk — a shrinking denominator — and
  printing does not stop it shrinking. The classification matters more: without it, a
  deleted `forze_postgres.kernel` would be indistinguishable from a missing `postgres`
  extra, and the gate's single load-bearing check would have a hole exactly where a rename
  lands. In the environment §3.1 specifies (`uv sync --all-groups --all-extras`, which
  both `just skills-check` and the CI quality job run) the skip count is zero, so the
  default never fires in normal use.
- **Class:** `spec-gap`. Knowable at design time — the difference between "reported" and
  "enforced" is the theme the 7th-edition framework audit named, and §3.1 lands on the
  wrong side of it in one sentence while the rest of the RFC is on the right side.
- **Consequence:** running the gate in an environment without the full extras set now
  fails rather than passing over a subset. That is louder than the RFC describes and is
  the intended trade.
- **Proposed row (RFC 0040):** `ASSUMED` — an unchecked import is a failed import. Skips
  are reported and fail by default; `--allow-skips` exists for a partial local install and
  is never used in CI. A module whose root is absent from the wheel, or a missing `forze*`
  submodule of a root that imports, is a corpus defect and is never classed as a skip.

## D-005 — The gate is added to the CI path filter, or it is skipped by exactly the changes that break it

- **Touches:** RFC 0040 §4 ("CI: §3.1–§3.3 and §3.5 run in the existing test/quality
  job"). Unlisted — the RFC does not mention the filter.
- **RFC said:** compose into `just quality`, which the `quality` job runs.
- **Built:** `skills/**` and `tools/**` added to the `changes.code` paths filter in
  [`ci.yml`](../.github/workflows/ci.yml).
- **Because:** the `quality` job is conditional on `needs.changes.outputs.code == 'true'`,
  and that filter lists `src/**`, `tests/**`, `pyproject.toml` and friends. A skills-only
  pull request — the single change class most likely to break the corpus — would not have
  run the gate at all. The filter already carries a comment describing this exact failure
  mode for the gitmoji-excerpt guard; this is the same defect one file over.
- **Class:** `spec-gap`. Fully knowable from `ci.yml`, and already known: the precedent is
  written down in the file being edited.
- **Consequence:** a skills-only or checker-only change now runs the full quality job.
- **Proposed row (RFC 0040):** `ASSUMED` — a gate composed into `just quality` is
  incomplete until its inputs are in the `changes.code` filter. A conditional job is only
  as good as the paths that trigger it.

## D-006 — §3.4 gets its own scheduled workflow rather than a job in the nightly one

- **Touches:** RFC 0040 §4, which says this addition "adds one recipe to the existing
  `justfile` and one job to existing workflows rather than a parallel quality system",
  consistent with `AGENTS.md` operating rule 1.
- **RFC said:** one job, in an existing workflow.
- **Built:** a new [`skills-links.yml`](../.github/workflows/skills-links.yml), scheduled
  daily at 05:00 UTC.
- **Because:** the only existing scheduled workflow is `nightly.yml`, whose name, header
  and concurrency group are the DST matrix, and whose red/green means "the simulator found
  an interleaving". Folding a network sweep into it makes that signal ambiguous: a red
  nightly would no longer tell a reader which of two unrelated things failed without
  opening it. The rule §4 invokes is about not building a parallel quality *system*; one
  scheduled job with a different failure meaning is not that.
- **Class:** `spec-gap`. Knowable from `.github/workflows/` at design time.
- **Consequence:** one more workflow file. The sweep runs no `uv sync` and creates no
  virtualenv — this mode is standard-library only, following the precedent set by
  `nightly.yml`'s verdict job — so `just skills-links` and the scheduled run execute the
  same line, and the check cannot fail for want of an extra.
- **Proposed row (RFC 0040):** `ASSUMED` — §3.4 runs in its own scheduled workflow. A
  scheduled job's colour is its whole interface, so two failures that mean different
  things do not share one.

## D-007 — The local pre-commit gate never ran on a skills-only commit

- **Touches:** RFC 0040 §4. Unlisted — the RFC wires `just quality` and CI, and says
  nothing about the pre-commit hook that also runs `just quality`.
- **RFC said:** compose `just skills-check` into `just quality`.
- **Found:** [`.pre-commit-config.yaml`](../.pre-commit-config.yaml) opens with
  `exclude: ^(\.agents/)?skills/`, which applies to every hook including the local
  `quality` one. Because that hook was selected by staged paths like any other, a commit
  touching only `skills/` matched no files and ran **no hooks at all** — the corpus gate
  included.
- **Built:** `always_run: true` on the `quality` hook.
- **Because:** the exclude is right for the file-scanning hooks it was written for
  (gitleaks, end-of-file-fixer) and wrong for a whole-repository gate, which has no
  business being selected by staged paths at all. This is D-005 one layer down: the same
  blind spot, in the local gate rather than the CI one, and reached by the same change
  class.
- **Class:** `spec-gap`. Knowable from `.pre-commit-config.yaml` before any code existed.
  It surfaced during execution only because the corpus fix and the gate landed in
  different commits, and the commit carrying the fix visibly ran nothing.
- **Consequence:** `just quality` now runs on every commit rather than on commits that
  happen to touch a matched path. Slightly more work per commit; the alternative is a
  gate that skips its own subject.
- **Proposed row (RFC 0040):** `ASSUMED` — a whole-repository gate is `always_run`. Path
  selection is for hooks that read the paths; a gate that reads the repository must not
  inherit a file-scoped exclude.

**Deliberately not applied:** §3.4 specifies "an explicit connect **and** read timeout".
The standard library expresses both as one socket timeout, which bounds establishing the
connection and every subsequent read. Both are bounded; they share one number. No third-
party HTTP client was added for the sake of splitting them, since §4 requires the checker
be standard library only.

**Also deliberately not applied:** no `CHANGELOG.md` entry. `CONTRIBUTING.md` → Changelog
excludes CI updates and test-only changes, and this unit is a gate plus its tests plus a
maintainer-facing `AUTHORING.md` edit. The one shipped-artifact change (D-003's
anti-patterns section) is a small docs addition inside a skill, not a public API or
migration fact.

## Decision-row outcomes — 2026-08-15

All seven proposals accepted, one at a higher grade than proposed, plus one refusal that
exists only here. RFC 0040 had no decision table before this; §8 is the table these rows
opened, and every row in it carries the entry it came from.

| RFC | Row | Outcome | Grade | Decision | From |
|---|---|---|---|---|---|
| 0040 | 1 | Accepted | `ASSUMED` | Fenced blocks are dedented by the opening fence's own indentation before parsing | D-001 |
| 0040 | 2 | Accepted | `ASSUMED` | §1's measured-state table is a snapshot superseded by the checker's output, not corrected in place | D-002 |
| 0040 | 3 | Accepted, **grade raised** | `LOCKED` (proposed `ASSUMED`) | The corpus is fixed to meet a gate, never the gate softened to meet the corpus | D-003 |
| 0040 | 4 | Accepted | `ASSUMED` | An unchecked import is a failed import; skips fail by default, `--allow-skips` never used in CI | D-004 |
| 0040 | 5 | Accepted | `ASSUMED` | A gate in `just quality` is incomplete until its inputs are in the `changes.code` filter | D-005 |
| 0040 | 6 | Accepted | `ASSUMED` | §3.4 runs in its own scheduled workflow, not as a job in `nightly.yml` | D-006 |
| 0040 | 7 | Accepted | `ASSUMED` | A whole-repository gate is `always_run` in pre-commit | D-007 |
| 0040 | — | **Refused** | — | Correcting §1's counts to 127 / 237 / 64 in place. A reader cannot distinguish a corrected measurement from a laundered one, and the distinction is the only thing this log protects — the numbers live in D-002 instead | D-002 |

Two notes on the grades, because the reasoning is the part that does not survive in a
table:

- **Row 3 is the only `LOCKED` one, and deliberately.** It is §2's no-`baseline.txt`
  argument in operational form, and the moment it binds is when an executor under time
  pressure finds a pre-existing failure and relaxing one predicate looks obviously
  correct. That is the case that wants a second reader, which is what the grade buys.
- **Rows 4 and 6 are departures from the RFC's letter**, accepted as such rather than
  quietly absorbed. §3.1's final paragraph stops at reporting a skip; §4 asks for a job in
  an existing workflow. Both sections stand as written and both rows override them.

## Audit findings — 2026-08-15

Adversarial pass over the whole branch: 5 commits, 15 files, +1985/-6, against merge base
`381eb39d5`. Ran the suite, measured patch coverage over `tools/` specifically, and swept
the real corpus with hand-injected mutations. Seven findings, all fixed on the branch —
the last of them found by re-auditing one of the fixes.

| # | Severity | Finding | Status |
|---|---|---|---|
| A-1 | **High** | The gate passes green on a corpus it never read. Two ways in: a block fenced ` ```py ` (a normal spelling) matched no language and was invisible to both the syntax and import checks, so a corpus whose examples all used it reported `0/0 resolved · ok`; and a zero denominator was never itself refused, so any future extractor break — a renamed fence convention, a glob that stops matching — turns the gate silently green rather than red. Reproduced: a `py`-fenced `from forze_nonexistent import Broken` exited 0 | Fixed — `PYTHON_LANGS = {python, py, python3}`, and both `check_syntax` and `check_structure` refuse an empty denominator at the seam that knows it |
| A-2 | Medium | §3.3 requires the `latest` segment on every published-docs link; the check read only parsed Markdown links, so a bare URL in prose — the easier spelling to write by accident — was unguarded and would 404 for every reader | Fixed — `_check_version_segment` scans the raw text, matching what `collect_published_urls` already did for the liveness sweep |
| A-3 | Medium | `__main__.py` was 0% covered. Both its detection branches — the `--allow-skips` policy from D-004 and the empty-URL refusal in the liveness sweep — are code that only runs when something is wrong, which is exactly the code that must not be dead | Fixed — CLI tests, including a stub package that is installed and genuinely will not import, which drives the skip policy deterministically instead of skipping when the local environment happens to be complete |
| A-4 | Low | `Document.section()` matched a heading by text at any depth, so `#### Anti-patterns` satisfied a check whose message says `## Anti-patterns`. The checker's own error message was untrue of what it required | Fixed — the level is matched, not just the text |
| A-5 | Low | An unclosed fence silently absorbed the rest of the file, taking its headings and links out of every other check with it — a structural failure presenting as a missing `## Reference` section somewhere unrelated | Fixed — `CodeBlock.closed`, reported directly |
| A-7 | Low | **Found by re-auditing the A-3 fix.** The CLI tests it added resolved `skills/` and `pyproject.toml` against the working directory, so `pytest` invoked from anywhere but the repository root failed three tests. Every sibling guard test in `tests/unit/` anchors on `Path(__file__).resolve().parents[2]`; these did not | Fixed — anchored the same way. Reproduced by running the suite from `tests/` (3 failed), then green from both directories |
| A-6 | Low | The scheduled sweep had no `timeout-minutes`. Per-request timeouts and pacing bound the rate and each attempt, but the worst case (every URL exhausting its retry budget) is ~50 minutes, and nothing bounded the job below the runner's six-hour default | Fixed — `timeout-minutes: 20` |

**Sabotage sweep: 8 mutations, 8 killed.** Against the real corpus, reverted after each:
a removed `src/` re-export (`VaultClient`), a broken cross-skill link, a link escaping the
published tree, a `fragment` marker on a healthy block, a skill deleted from the index
table, plus three against the fixes above — a `py`-fenced broken import, a `latest`
segment dropped from a prose URL, and a required heading demoted to `####`. Each was
reported with the file, line and specific cause; the corpus returned green after every
revert. This is RFC §7's behavioral criterion, discharged against the real corpus rather
than only the synthetic one the unit tests use.

**Patch coverage over `tools/`: 79.9% → 94.2%** (52 tests). Residue: `links._fetch` (the
real network call — exercised by `just skills-links`, not by the suite) and the
environment-skip branches that need a partly-installed environment to reach.

**What remains distrusted.**

- **Nothing lints `tools/`.** `ruff`, `ruff format` and `mypy` were run over it by hand
  and are clean, but `just quality` scopes all three to `src/`, so the next edit has no
  gate. Same standing gap as `.github/scripts/`; see *Carried into the next unit*.
- **The scheduled workflow has never run.** Its logic was exercised locally
  (`just skills-links`: 64/64 live) and `zizmor` passes, but cron firing, the step summary
  and the job timeout are unverified until the first scheduled run.
- **The `--allow-skips` path is proven against a stub, not a real missing extra.** The
  stub reproduces the failure shape (a shipped package whose third-party import is
  absent), which is the mechanism that matters, but no run in a genuinely partial
  environment has happened.
- **Semantic staleness is out of scope by design** (RFC §5): an import can resolve while
  the prose beside it describes behavior that changed. Nothing here narrows that.

## Review findings — 2026-08-15

PR #376. Five findings from CodeRabbit, CodeAnt, Greptile and CodeFactor, all fixed; two
of them are defects the self-audit above missed, which is why they are recorded beside it
rather than only in the pull request.

| # | Severity | Finding | Status |
|---|---|---|---|
| R-1 | **High** | `_symbol_exists` resolved a submodule with `find_spec`, which locates a file without executing it. A submodule that exists and raises during initialization therefore has a spec and no binding, so the gate reported `1/1 resolved · ok` for an example that raises for any reader who runs it. Reproduced with a stub package whose `broken.py` raises at import time (CodeAnt) | Fixed — the check now runs the same import the corpus line does, classified through the shared `_import_status` so importing for real cannot reclassify a missing extra as a corpus defect |
| R-2 | **High** | The scheduled sweep's `timeout-minutes: 20` is below its own worst case. 64 URLs x (3 attempts x 15 s + 6 s backoff) plus pacing is ~55 minutes, and `_run_liveness` prints only after finishing — so a total outage burned an hour and reported nothing. **The audit above computed the same ~50 minutes and then set 20 anyway**, which is the finding within the finding (Greptile, twice) | Fixed — `LinkPolicy.budget_seconds` (900 s) bounds the sweep itself and every URL it did not reach is reported **unchecked**, neither dead nor live; the job limit is now a backstop around the sweep rather than the thing deciding how much got checked |
| R-3 | Medium | `--pyproject` passed straight to the loader, so a missing, malformed or structurally different file raised `FileNotFoundError` / `TOMLDecodeError` / `KeyError` while `--corpus` returned a controlled 2. Both are path arguments; only one failed like one (CodeAnt) | Fixed — guarded, exits 2 naming the file and the error |
| R-4 | Medium | The log and `INDEX.md` both said an RFC's text is never edited, while this branch appended a decision table to RFC 0040 — consistent only because of the acceptance step neither of them named (CodeRabbit) | Fixed — the carve-out is stated in both: prose never, an accepted row citing its entry yes |
| R-5 | Low | `INDEX.md`'s row for 0040 still described the pre-execution world in the present tense — "zero CI coverage", 236/236, 94/94 (CodeRabbit); plus bandit `B310` on `urlopen` and a complexity flag on `check_structure` (CodeFactor) | Fixed — row reframed as motivation with the gate's live denominators; scheme allowlist enforced in the fetcher and annotated for bandit; `check_structure` split into shape, link and parity passes |

**Refused nothing.** Every finding this round was real. One reviewer suggestion was
answered rather than applied: retiring RFC 0040 from `rfcs/` per the index's lifecycle
rule, because that rule fires "once their work has landed" and the branch is unmerged —
see *Carried into the next unit*.

**R-2 is the entry worth re-reading.** The audit did not miss the number; it wrote the
number down and then chose a bound that contradicted it. A residue note ("worst case ~50
minutes") sitting next to a 20-minute limit is not a record of a decision, it is a defect
with a paper trail — and nothing in the audit's own checks looks for a claim contradicting
a value in the same document.

## Rules distilled

- **A doc-extraction bug and a doc defect are indistinguishable in the report, so
  calibrate the extractor before believing its census.** The corpus's "one known failure"
  was an `IndentationError` the extractor caused by not dedenting nested fences — and a
  gate built on that measurement would have opened with a tolerated failure on day one.
  (D-001, D-002.)
- **"Reported" is not "enforced" — a skip that prints is still a pass.** A gate that
  narrates what it could not check, in the output of a run nobody reads because it was
  green, has a shrinking denominator and no alarm on it. (D-004.)
- **A conditional CI job is only as strong as its paths filter, and the filter's blind
  spot is always the new thing.** A gate over `skills/` composed into a job triggered by
  `src/**` runs on every change except the ones that can break it. (D-005.)
- **Composing a check into `just quality` buys you every path filter that guards it —
  audit all of them, not the one you were looking at.** The same gate was skipped twice
  over for the same change class, once by `ci.yml`'s `changes.code` filter and once by
  `.pre-commit-config.yaml`'s top-level exclude, and finding the first did not surface the
  second. (D-005, D-007.)
- **A gate that selects what it checks has a spelling it does not recognize, and that
  spelling is a hole shaped exactly like a pass.** ` ```py ` is Python to every reader and
  was Python to nothing in the checker; the corpus happened not to use it, which is luck,
  not coverage. Enumerate the aliases of anything you filter on. (A-1.)
- **Refuse the empty denominator at the seam that computes it.** "0/0 checked, ok" is what
  every extractor looks like after it breaks, and no caller downstream can tell it apart
  from a clean corpus. (A-1.)
- **Where a check's message names a shape, check that shape — not a weaker one that
  happens to be easier to match.** `## Anti-patterns` was enforced as "a heading with this
  text at any depth", so the error message was a claim the code did not keep. (A-4.)
- **A number in prose and a number in config are a claim and a setting, and nothing checks
  them against each other.** The audit wrote "worst case ~50 minutes" into its own residue
  and set a 20-minute job limit on the same branch; both survived a full self-audit because
  no pass asks whether a document contradicts a value beside it. (R-2.)
- **Bound the work where the work is, not where the runner kills it.** A sweep whose only
  duration limit is the CI job's gets terminated mid-run having reported nothing — the
  budget belongs in the policy, and everything past it is reported unchecked rather than
  dropped. (R-2.)
- **An audit fix is new code and inherits the surroundings' discipline like any other.**
  The tests added to close a coverage gap resolved paths against the working directory
  while every sibling guard test anchors on `__file__` — a defect introduced by the pass
  that was hunting defects, and found only because the fixes were audited too. (A-7.)
- **Measure the property the gate will require, not the properties that are easy to
  count.** §1 measured blocks, imports, URLs and links and pronounced the corpus green;
  the one structural rule §3.3 went on to require was the one thing never counted, and it
  was already failing. (D-003.)

## Carried into the next unit

- **`tools/` is outside every linter's scope**, as `.github/scripts/` already is:
  `just quality` runs `ruff check src`, `mypy src` and `vulture` over `src/` only. The new
  checker is kept clean against `ruff`, `ruff format` and `mypy` by hand (only `T20`,
  print-in-a-CLI, is suppressed by not linting), but nothing enforces that. Extending the
  lint scope to `tools/` and `.github/scripts/` is a repository-wide policy change this
  RFC does not authorize.
- **The census is report-only and currently reads 19 imported / 3 prose-only / 7 absent**
  of 29 wheel packages. Absent: `forze_cli`, `forze_dst`, `forze_duckdb`,
  `forze_firestore`, `forze_kafka`, `forze_meilisearch`, `forze_mongo`. Prose-only:
  `forze_mcp`, `forze_neo4j`, `forze_socketio`. RFC 0042 owns what that number must be.
- **RFC 0041's index↔reference parity check** is the extension point: `_check_index_parity`
  in `tools/skills_check/checks.py` currently reads `skills/README.md`'s table, which is
  the pre-0041 shape.
- **The `fragment` marker has zero users.** If the corpus never acquires one, a later unit
  should decide whether the mechanism earns its place or the rule becomes "every block
  parses, full stop".

---

# Unit 2 · Skills consolidation

Branch `feature/skills-consolidation`. RFC 0041 in full — the §6 map, the §5 routing index,
the §9 execution order, and the §7 hard cut. Extends RFC 0040's gate to the new shape.

**Drift count: 0.** Three entries: one `spec-gap` pair that halted execution before any file
was written (D-008, D-009), and one `discovery` (D-010).

Both halts were surfaced and resolved by the author before execution started, which is the
whole point of the plan gate — §6.1 makes RFC 0041 the sole authority over the file set, so
neither was execution's to decide.

## D-008 — The locked 48-file map contradicts §2's own splitting rules

- **Touches:** RFC 0041 §6 (locked map), §2 rules 3 and 4, §10's size criterion.
- **RFC said:** 48 reference files; and separately, "60–250 lines. Under 60 usually means it
  belongs with its neighbour", plus "a file that is only ever read together with another is
  not a separate file".
- **Found:** projecting every mapped section before writing anything, **20 of the 46 mapped
  files came out under 60 lines**, and `mcp` and `authz` at **4 lines each** — the exact
  shape rule 4 exists to forbid. The two locked statements could not both hold.
- **Because:** the map was built by routing sections, and §2's floor was written about the
  files those routes produce. Nothing had multiplied the two together.
- **Class:** `spec-gap`. Fully knowable at design time — it is arithmetic over the map and
  the corpus, both of which existed when the RFC was written.
- **Consequence:** halted before writing any file; the author merged five destinations named
  in **no §5 bundle**, so the routing table is untouched: `mcp` → `fastapi-generated-routes`,
  `authz` → `authn`, `deadlines` → `resilience`, `caching` → `document-facade`,
  `tenancy-admin` → `tenancy`. Count 48 → 43. Ten files remain under 60 and are recorded in
  D-010 rather than merged, because each is a distinct job or a §5 bundle member.
- **Proposed row (RFC 0041):** `LOCKED` — the reference count is a *consequence* of §2's
  splitting rules, never an input to them. A map is checked against the floor before it is
  called locked.

## D-009 — One section had no destination, so §6's "nothing is dropped" was false

- **Touches:** RFC 0041 §6, first line.
- **RFC said:** "Every current `##`/`###` section has exactly one destination; nothing is
  dropped."
- **Found:** `forze-resilience-deadlines` §Gotchas — 7 lines, four bullets — appears nowhere
  in the map. Every other section of every other skill does.
- **Because:** the map routes `resilience-deadlines` into three destinations by name and the
  §Gotchas heading is not among them. A completeness claim was asserted rather than checked.
- **Class:** `spec-gap`. A script over the map and the corpus finds it in seconds, and that
  is what found it.
- **Consequence:** amended §6 to route it — the retry, rate-limiter and bulkhead bullets to
  `resilience.md`, the `mutates_shared_state` bullet to `shutdown-fleet.md`. The extraction
  script now asserts zero orphaned sections, so the claim is mechanically true rather than
  asserted.
- **Proposed row (RFC 0041):** `ASSUMED` — a completeness claim over a map is checked by
  script before the map is locked. "Nothing is dropped" is a testable statement.

## D-010 — Eleven references remain under the 60-line floor, with reasons

- **Touches:** RFC 0041 §10 ("none is under 60 without a recorded reason") and §2 rule 3.
- **RFC said:** a reason must be recorded. This is that record.
- **Found:** after the D-008 merges, seam repair, routed anti-patterns and reference links,
  eleven files sit below the floor. Each is one complete job, and six of the eleven are named
  in a §5 bundle — merging them would fold two jobs into one file to satisfy a line count.

  Line counts as of `05d004c`, and they have already moved once inside this branch: B-3's
  import repairs added a line or two to several of these files. That is the carried item
  below arriving early rather than a separate defect — a hand-maintained table of numbers
  nothing recomputes is wrong by default, and the reasons, not the counts, are the record.

  | Lines | Reference | Why it stays |
  |---|---|---|
  | 34 | `architecture` | A primer, read first and once. Length is the point. |
  | 37 | `testing-with-mock` | Named in two §5 bundles. "Test it with the mock" is a whole job that is genuinely short. |
  | 43 | `outbox-notifications` | Stage-in-transaction/relay-after-commit is one procedure with one correct shape. |
  | 47 | `deps-resolution` | §5 bundle member; folding it into `runtime-lifecycle` would recreate the over-large file this RFC split. |
  | 47 | `oidc` | External IdPs are a distinct decision from the authn pipeline beside it. |
  | 49 | `aggregate-kit` | §5 bundle member and the single-declaration story; deliberately not the models. |
  | 51 | `shutdown-fleet` | Drain, quiesce and fleet posture are one operational procedure. |
  | 51 | `spec-naming-and-routes` | §5 bundle member, and the rule the whole corpus leans on. |
  | 52 | `secrets` | One lookup, cleanly separable from tenancy and authn. |
  | 54 | `logging-metrics` | Instrumenting a registry is one job; splitting logging from metrics would create two files always read together. |
  | 59 | `query-dsl` | §5 bundle member. Filter, sort, projection and paging are one vocabulary; the port that runs it is its own file. |

- **Class:** `discovery`. The exact residue is only knowable once the text has been moved,
  the seams repaired and the tails routed.
- **Consequence:** §10's criterion is met by record rather than by merging. If a later unit
  finds two of these always read together, rule 4 applies and they merge — that is the
  trigger, not the line count on its own.
- **Proposed row (RFC 0041):** `ASSUMED` — the 60-line floor is a smell, not a gate. A file
  below it is kept when it is one job and merging would fold two jobs together; the reason
  is recorded per file.

**Deliberately not applied:** §9 step 2 asks for "one commit per group so review is
tractable". The corpus move and the gate extension shipped as **one** commit instead. They
are not separable: `load_corpus` could not see `references/` at all, so any ordering that
splits them leaves a commit where the corpus is unchecked and the gate reports green over an
empty denominator. That was observed, not reasoned about — pre-commit stashed the gate change
and the old gate ran against the new corpus, reporting `0/0 python block(s) parsed`. RFC
0040's zero-denominator refusal (unit 1, A-1) is what turned it into a failure instead of a
pass.

## Audit findings — 2026-08-16

Adversarial pass over the branch: 3 commits, 60 files, +2952/-2603, against merge base
`668ca42f4`. Two findings, both fixed. B-3 was added later, from the §10 agent runs rather
than from this pass — three findings now, all fixed.

| # | Severity | Finding | Status |
|---|---|---|---|
| B-1 | Medium | **39 of the 43 references opened cold on a `##` heading**, with no sentence saying what the file covers or when a sibling is the better read. §6 calls prose repair "the real work" and the execution did the mechanical half: sections were moved and links rewritten, but the orientation those sections had from their surrounding narrative was left behind. A reader arriving from the index landed mid-topic in 39 of 43 cases | Fixed — an orienting paragraph per file, each naming the neighbouring reference where the boundary is easy to get wrong |
| B-2 | Medium | A file named `SKILL.md` nested under `references/` was matched by **no** loader branch: the skill glob is one level deep and the reference walk excluded by filename. It would ship — the installer copies the skill directory recursively — and be checked by nothing. Reproduced: a nested `SKILL.md` containing an unparseable block passed every gate | Fixed — references are excluded by *identity* (the set of loaded index paths) rather than by filename |
| B-3 | Low | Examples **used framework symbols they never imported**, so they could not be pasted into a file and run. Neither gate can see this: `ast.parse` accepts an undefined name and the import check resolves only the imports that *are* written. Surfaced by the §10 agent runs, not by the audit — three of the six independently reported it as a gap in the skill | Fixed, corpus now at zero. Measured against `main` first, because that decides scope: 2 were introduced (`record_event`, `SimulationConfig`, both in the net-new DST prose — the split itself introduced none) and 11 were inherited (`build_runtime`, `PostgresDepsModule`, `RedisDepsModule`, `S3DepsModule`, `SQSDepsModule`, `TemporalDepsModule`, `RoutedPostgresClient`, `attach_authn_routes`, `temporal_worker_lifecycle_step`, `DocumentSpec`, `ExecutionContext`). The inherited eleven are outside this RFC's scope and were fixed on request after being reported |

**Sabotage sweep: 5 mutations, 5 killed.** Against the real corpus, reverted after each: a
reference dropped from the index, an unindexed reference added, a second skill directory left
behind (§7's post-condition), a link escaping the published tree from a *reference* rather
than the index, and a broken reference-to-reference link. The fourth is the one worth naming
— it fails only because B-2's sibling defect was caught in the same pass: the escape rule was
originally keyed on `is_skill`, which left 43 of 44 published files unguarded, and a synthetic
test caught it before the sabotage did.

**Fidelity, mechanically:** 127 python blocks and 302 import assertions before the move; 135
and 318 immediately after it, with the deltas being exactly the new DST pair. All **237**
distinct import pairs from the old corpus are present in the new one, and the extraction
script asserts zero orphaned sections rather than trusting the map. The 318 is the figure at
the move, which is what makes it a fidelity measurement; the branch now reports **336**,
because B-3 added the fifteen imports those examples were calling without.

**What remains distrusted.**

- ~~**§10's behavioural criterion is not verified.**~~ **Verified 2026-08-16 — 6 of 6 rows,
  zero missed references.** Six agents, one per row, each given an isolated copy of the skill,
  a realistic request naming no file, and no access to this repository or the web. Measured
  with an inotify watcher on the six directories rather than by self-report, because
  `noatime` on both mounts rules out access times and an agent's account of what it read is
  the thing under test. Every agent opened every reference its row promises. Each also read
  1–10 beyond it, which is the routing table working as §5 describes rather than drift: run 3
  added `operation-composition` to wire the operation, run 4 added `authn` for the plane under
  the middleware, run 6 added `resilience` because the task mentioned retries. The self-reports
  matched the watcher exactly in all six.

  Two caveats on how much this establishes. The rows were exercised **one task each**, so what
  is verified is that each row is followable and was followed once, not that it survives every
  phrasing of its task. And the agents are the same model family as the author, which is the
  standing limit on any evaluation of routing written by the thing being routed.
- **The DST pair is new prose about a real API.** Every snippet in it was executed against
  the installed `forze_dst` — three errors were found and fixed that way, including an
  invented `probability=` kwarg — but the surrounding claims are review-checked only, and
  RFC 0040 §5 rules argument-level drift out of scope by design.
- **Ten references sit under the 60-line floor** with reasons recorded in D-010; nothing
  mechanically re-checks those reasons if a file later grows or shrinks.

**Also deliberately not applied:** RFC 0041 §1 and §7 still link to
`../skills/forze-wiring/SKILL.md` and name the 21 directories. Those links now dangle. The
prose describes the pre-execution state and is left exactly as written — correcting it would
make the RFC's own argument unreadable and is the laundering this log exists to prevent.
- **The scheduled sweep is unproven in CI** until its first cron firing (audit residue).
  Watch the first run for the step summary and the job timeout.
- **Mechanize row 5 rather than leaving it as prose.** Accepted 2026-08-15 with the
  follow-up scheduled, not done: a guard test that fails when a `just quality` input is
  absent from `ci.yml`'s `changes.code` filter. The rule was missed once already, and a
  rule that lives only in a decision table will be missed again the same way.
  `tests/unit/test_ci_matrix_guard.py` is the precedent for mechanizing a CI-config
  invariant. Out of scope for RFC 0040.
- **Row 6's trigger: a third scheduled check.** Folding the sweep into a renamed, general
  nightly workflow with per-job meaning was considered and deferred — worth doing when
  there is a third tenant, not a second, since it rewrites an unrelated workflow's
  identity.
- **The pre-commit exclude covers `.agents/skills/` but not `.agent/skills/` or
  `.claude/skills/`**, so the three byte-identical mirrors `AGENTS.md` says to treat as one
  unit get different pre-commit treatment. Predates this branch, left alone deliberately
  (row 7 fixed the gate without disturbing the exclude), and worth a look by whoever next
  touches the mirrors.

## Review findings — 2026-08-16

PR #377. Five findings from CodeRabbit and Greptile, all fixed, none refuted. Two are code
defects; three are the record contradicting itself.

| # | Severity | Finding | Status |
|---|---|---|---|
| R-6 | **Medium** | Index parity matched references **one level** under the skill directory while the loader walks recursively, so a nested file was in neither set — routed by nothing, reported by nothing, and copied out by an installer that recurses. Every other check passes such a file (Greptile) | Fixed — parity compares paths relative to the skill directory at any depth. Reproduced first: the obvious repro is caught by *other* checks, so it took a nested file with a `## Reference` section and no relative links to show the hole |
| R-7 | **Medium** | The link-escape rule drew its boundary at the corpus root, so a shipped link to `skills/README.md` or `skills/AUTHORING.md` resolved here and dangled wherever the skill is installed — an install copies `forze-skills/` and leaves its siblings behind (Greptile) | Fixed — the boundary is the skill directory, the unit the installer actually copies |
| R-8 | Low | §6's opening still claimed every section has **exactly one** destination, which D-009's own fix falsified: routing `resilience-deadlines` §Gotchas split it by bullet across two files (CodeRabbit) | Fixed — "at least one", with the split named in the opening and its provenance already per-bullet in the map |
| R-9 | Low | D-010 said "eight of the ten" references under the floor are named in a §5 bundle. Three things were wrong: the count is **six**, the set is **eleven** (`query-dsl`, 59 lines, was missing from the table entirely), and every line number had drifted (CodeRabbit found the first) | Fixed — table recomputed, `query-dsl` added with its reason, counts stamped with the commit they were taken at |
| R-10 | Low | The audit summary said "Two findings, both fixed" above a table listing B-1 to B-3, and the fidelity paragraph reported 318 imports where the branch reports 336 (CodeRabbit) | Fixed — B-3's later provenance stated; 318 kept as the figure *at the move*, which is what makes it a fidelity measurement, with 336 named as the current count and why |

**R-6 and R-7 are one defect wearing two faces, and it is B-2's.** B-2 taught the *loader*
that a nested file ships. Neither downstream check learned it, so the audit fixed the
component it was looking at and left two consumers holding the old assumption. A fix that
changes what a shared structure means has to be followed to every reader of that structure —
the audit checked that the loader was right, not that anything else still was.

**R-9 is the cost of a hand-maintained table.** Its numbers went stale inside the same
branch, from a commit whose subject says nothing about line counts. The carried item calls
for a check; until there is one, every number in that table is wrong by default.

## Rules distilled

- **Multiply a locked map out against its own sizing rule before calling it locked.** Both
  halves of RFC 0041 were written carefully and neither was checked against the other; the
  arithmetic that showed 20 files under the floor and two at 4 lines took one script and
  existed to be run at design time. (D-008.)
- **A completeness claim over a map — "nothing is dropped" — is a testable statement, so
  test it.** One section of one skill had no destination, and the sentence asserting
  otherwise had been true of every earlier draft. (D-009.)
- **Moving text is not migrating it.** Links can be rewritten mechanically and imports
  verified mechanically, and the corpus can still be worse to read: 39 of 43 files kept
  their content and lost the orientation their surrounding narrative gave them. The
  mechanical half passing every gate is what makes this easy to call done. (B-1.)
- **Exclude by identity, not by name.** A loader that skips "files called `SKILL.md`" leaves
  one nested somewhere in neither bucket; a loader that skips "the index files I loaded"
  cannot. The same shape as keying a published-file rule on `is_skill`. (B-2.)
- **A structural change and the gate that checks it are one commit.** Splitting them leaves a
  commit where the corpus is unchecked and the gate green over an empty denominator — which
  is not a hypothetical here: pre-commit stashed the gate change and the old gate reported
  `0/0 python block(s) parsed` against the new corpus. (D-010's note.)

## Carried into the next unit

- **Nothing mechanically catches a used-but-unimported symbol.** The corpus is now at zero
  (B-3), but that was measured by a throwaway script, not a gate: the count can regress on the
  next edit and no check would notice. A real check has to resolve each block's free names
  against the imports its own file supplies, and must distinguish a framework symbol from the
  reader's own placeholder — `Project` and `ResourceName` are *meant* to be undefined, which is
  why the naive version reports 128 findings for 13 real ones. That discrimination is the whole
  design problem, and it is why this is a note rather than a gate.
- **A row is verified at one phrasing, not as a contract.** The §10 runs cover six tasks. A row
  reworded, or a seventh added, is an unexercised case, and nothing re-runs the check.
- **RFC 0042 lands on this shape.** Its work is import blocks in existing reference files,
  which §6.1 says needs no amendment; a new file does. The parity gate now enforces that. Its
  own evidence table still cites the 21-directory corpus (`forze-fastapi-interface/SKILL.md`
  at §81), so whoever executes it re-measures against `references/` first — the D1/D2 grades
  were assigned to files that no longer exist.
- **RFC 0041 §1/§7 links dangle by design.** They describe the pre-execution state. If a
  future gate ever checks links under `rfcs/`, these are the expected failures and the
  answer is to exempt historical prose, not to rewrite it.
- **The reference-size reasons in D-010 are a record, not a check.** Nothing notices if
  `secrets` grows to 300 lines or `architecture` shrinks to 10.

---

# Unit 3 · Skills coverage ratchet

Branch `feature/skills-coverage-ratchet`. RFC 0042, all of it — the 13-unit content tranche
and the ratchet that holds it.

**Drift count: 0.** Two halts on `LOCKED` material were surfaced before any file was
written and resolved by the author (D-011, D-012); three further departures are `discovery`
or `spec-gap`.

## D-011 — A subdivided package keeps its own census unit

- **Touches:** RFC 0042 §1.1 (the unit rule) and §4.1 ("the other 19 units"). `LOCKED` —
  §Status locks the doctrine and the ratchet, so the executor halted rather than deciding.
- **RFC said:** two things that do not reconcile. §1.1 defines the unit as "the import root,
  subdivided wherever an extra draws a boundary inside a package". §4.1 then counts "the
  other 19 units", which is the *package* count, and assigns them D1 by observation.
- **Found:** the two readings give different denominators, and the difference is not
  cosmetic — it decides what the no-doctrine rule fires on. Replacing a subdivided root with
  its submodules drops `forze_kms` from the list entirely; keeping both makes 38 units where
  §4.1's arithmetic implies 29.
- **Because:** a package can gain an uncovered submodule while its root stays green on some
  other submodule's import. That is the exact failure §1.1 exists to catch, and dropping the
  root trades one blind spot for another.
- **Class:** `spec-gap` — knowable from the document alone, and found by multiplying the
  rule out against the real package and extras lists before writing the manifest.
- **Consequence:** 38 units — 29 packages, 8 extra-drawn sub-units, and
  `forze_identity.authz` on merit. §4.1's "19" is a stale figure describing the
  package-keyed census that preceded the rule.
- **Proposed row (RFC 0042):** `LOCKED` — subdivision *adds* a unit and never replaces the
  root; the doctrine map is total over that combined list.

## D-012 — `forze_mock.server` is a census unit nobody triaged

- **Touches:** RFC 0042 §4 (triage) and §5.1 (the extras mapping). `LOCKED`.
- **RFC said:** §5.1 left the row as *"`mock-server` — to be confirmed at execution, the
  module is not named by the extra"*. §4 triages ten packages and four sub-units, and this
  is in neither table.
- **Found:** the module exists and is `forze_mock.server`, confirming the row. Nothing in
  the corpus imports it. So the extras rule makes it a unit, §5's no-doctrine rule fails the
  build on it, and the RFC supplies no answer — the build would have broken on day one over
  a decision the document never made.
- **Because:** §5.1's open row was read as a naming question. It was also a triage question,
  because confirming the mapping creates a unit that then needs a doctrine.
- **Class:** `spec-gap`.
- **Consequence:** D2, and covered. Serving the mock over HTTP is a choice an application
  author makes, which rules out D3, but it is reached like the rest of `forze_mock`, which
  is already well covered — the anchor is the whole requirement.
- **Proposed row (RFC 0042):** `ASSUMED` — confirming an extra's module mapping is also a
  triage decision, and §5.1's open rows should carry a doctrine alongside the name.

## D-013 — The triage table's evidence describes a corpus that no longer exists

- **Touches:** RFC 0042 §2 and §4, which cite `forze-documents-search`,
  `forze-graph-contracts`, `forze-fastapi-interface` and `forze-realtime`.
- **RFC said:** for 12 of the 13 units, "the fix is a four-line import-plus-wiring block
  next to a paragraph that already exists".
- **Found:** those four skills were deleted by RFC 0041, so every destination had to be
  re-derived against the 43 reference files. The premise survives the move — every backend
  is still discussed by name — but five packages (`forze_mongo`, `forze_meilisearch`,
  `forze_firestore`, `forze_kafka`, `forze_duckdb`) had **no occurrence of their package
  name anywhere in the corpus**, only of the backend's human name.
- **Class:** `discovery` — RFC 0042 was written against the pre-consolidation corpus and
  §6 explicitly allows either sequencing.
- **Consequence:** destinations re-derived; recorded here so the next reader does not try
  to follow §4's links. Also: `forze_dst` was promoted to D1 by §4 and **satisfied by RFC
  0041**, so the committed tranche is nine D1 units of new content, not ten — and lands at
  13 again only because D-012 added one.

## D-014 — Content committed before the gate that enforces it

- **Touches:** RFC 0042 §6, execution steps 2 → 3 → 4.
- **RFC said:** extend the census to the unit rule and re-measure *before* the content
  work, "or the content work is aimed at the wrong list".
- **Built:** the measurement came first, as instructed — the unit rule was implemented and
  run, and it is what produced the list of 13. But it was **committed** after the content,
  in the order content → mechanism.
- **Because:** an enforcing census with 13 unproven units is a red build. Committing it
  first leaves an intermediate commit that fails its own gate, which is the mirror image of
  unit 2's D-010 note: there the risk was a green gate over an empty denominator, here it
  is a red gate over incomplete content. Both are commits that cannot be checked out and
  trusted.
- **Class:** `discovery`.
- **Consequence:** every commit on this branch is green. The RFC's ordering constraint is
  about *aim*, and aim was preserved; only the commit boundary moved.

**Deliberately not applied:** the two keyword-argument errors below argue for a gate that
checks call kwargs against real signatures, and RFC 0040 §5 rules argument-level drift out
of scope by design. It stays out of scope. A one-off script did the checking instead, and
the case for promoting it is recorded under *Carried into the next unit* rather than
acted on here.

## Audit findings — 2026-08-16

Adversarial pass over the branch: 3 commits, 14 files, against merge base `e9e909781`.
Four findings, all fixed. Two are defects in content the import gate reports as green.

| # | Severity | Finding | Status |
|---|---|---|---|
| C-1 | **Medium** | Two of the new blocks called a real function with **keyword arguments it does not accept** — `register_tools(exposed=…, auth=…)` and `ForzeSocketIOAdapter(server=…, router=…)`. Both import cleanly, so the gate resolved every symbol and reported green on a snippet that raises `TypeError` for anyone who runs it. RFC 0040 §5 rules argument-level drift out of scope by design, so **nothing in CI can see this** | Fixed against the real signatures and the authoritative docs page. Then swept: a one-off checker resolved every call in the corpus whose callee was imported from a `forze*` module and compared its keywords to the live signature — **284 calls, 0 bad keywords** remaining |
| C-2 | **Medium** | A Meilisearch claim was wrong in the consequential direction. I wrote that an attribute the engine was never told about cannot be filtered — implying the lists must be declared. They **default** from the `SearchSpec`; the hazard is the opposite, that *pinning* one overrides the derivation and silently drops a declared field | Fixed by reading `_filterable_attributes` rather than the config docstring, which says only "override … for ensure_index". The corrected text also carries the facetable-field exception the adapter enforces |
| C-3 | **Medium** | A manifest with every unit in D3 or D4 would report `0/0 D1+D2 unit(s) proven` and pass — the zero-denominator vacuous pass RFC 0040's A-1 refused everywhere else, reintroduced in the one check whose entire job is coverage. Not reachable by deleting rows (totality catches that), only by triaging everything out of scope | Fixed — a census with nothing to prove is refused, with a test that is red without it |
| C-4 | Low | The summary line printed `37/37 D1+D2 unit(s) proven` while the check was failing on manifest violations — a ratio computed from a unit list that had just failed to validate | Fixed — a broken manifest is the headline, because the denominator is not yet trustworthy |

**Sabotage sweep: 5 mutations, 5 killed.** Against the real corpus and the real manifest,
reverted after each: a D1 unit losing its last import, a doctrine row deleted, a D3 with no
rationale, a subdividing extra pointed at a module that does not exist, and a D2 anchor
demoted from an import to a sentence.

**§7's injected regression, run twice against this repository — not only against the
fixture.** `src/forze_opensearch` added to the wheel targets fails with *"census unit
`forze_opensearch` has no doctrine"*. A `kms-azure` extra added to
`[project.optional-dependencies]` fails with *"extra `kms-azure` is in no table"* — and that
is the one worth naming, because `forze_kms` is already green, so a wheel-targets-only
ratchet sees nothing at all. **The first attempt at this injection silently did not
apply** — the string it patched did not match the file's actual indentation, and the run
came back green. A sabotage that does not land looks exactly like a gate that works.

**What remains distrusted.**

- **Nothing checks call arguments, and C-1 shows one hour of writing produces two errors.**
  The 284-call sweep was a scratch script; the corpus can regress to a `TypeError` example
  on the next edit with every gate green. This is the strongest candidate the skills work
  has produced for a new gate, and it is deliberately not one here.
- **Positional arguments and value types are unchecked even by that script.** It compares
  keyword names only, so `MockApp(build_app=…, deps=(), seed=…)` is verified to have those
  parameters and not that a `SeedPlan` is what `seed` wants.
- **The prose beside each block is review-checked only.** Every distinctive claim was
  traced to a source docstring or an adapter before being written — which is how C-2 was
  caught — but that is a procedure, not a gate.

## Decision-row outcomes — 2026-08-16

Both halts were put to the author before any file was written, with a recommendation and the
alternatives. Both recommendations were accepted unchanged; the remaining three rows were
proposed at reconciliation and accepted. Nothing was refused this unit.

| RFC | Row | Outcome | Grade | Decision | From |
|---|---|---|---|---|---|
| 0042 | 1 | accepted | `LOCKED` | Subdivision adds a unit, never replaces the root — 38 units | D-011 |
| 0042 | 2 | accepted | `ASSUMED` | Confirming an extra's mapping also assigns a doctrine; `forze_mock.server` is D2 | D-012 |
| 0042 | 3 | accepted | `ASSUMED` | `forze_dst` discharged by RFC 0041; §4's evidence links are stale | D-013 |
| 0042 | 4 | accepted | `ASSUMED` | Measure before the content, commit after it | D-014 |
| 0042 | 5 | accepted | `ASSUMED` | A census with no D1 or D2 unit is refused | C-3 |

## Rules distilled

- **Confirming a mapping is also a triage decision.** §5.1's open row asked only what module
  `mock-server` names. Answering it created a census unit, which then needed a doctrine the
  RFC never assigned — and the build would have failed on day one over a decision nobody
  made. An open row that produces a new entity leaves two questions open, not one. (D-012.)
- **When a rule and a count disagree, the count is the stale one.** §1.1 stated the unit rule
  and §4.1 counted units the old way. Prose survives a rule change; arithmetic derived from
  the superseded rule does not, and reads as authoritative. (D-011.)
- **A gate's blind spot migrates into whatever it green-lights.** The import gate checks
  symbols, so the errors that survived were in arguments. Writing to a gate optimises for the
  gate; the unchecked dimension is where the defects go. (C-1.)
- **Read the implementation, not the field's docstring, before writing what a knob does.**
  `filterable_attributes` is documented as "override … for ensure_index"; only the adapter
  says what happens when it is `None`, which is the case every reader is in. (C-2.)
- **Every new coverage number needs its zero case refused explicitly.** "0/0 proven" is a
  passing ratio. This is A-1 from unit 1 arriving in a new check, which is the fourth time
  the same shape has appeared in this file. (C-3.)
- **A sabotage that does not apply reports green.** The first stub-package injection patched
  a string that did not match the file, and the run passed. Assert that the mutation landed
  before believing what the gate says about it. (Audit note.)

## Carried into the next unit

- **The skills epic closes here.** RFC 0040 built the gates, 0041 restructured the corpus,
  0042 decided what it must cover and made that decision enforceable. `INDEX.md`'s next free
  number is 0043 and no further RFC in this family exists.
- **A call-argument gate is the outstanding candidate.** C-1 plus unit 2's B-3 are the same
  category — a snippet that imports cleanly and cannot be run. B-3 was free names, C-1 is
  keyword arguments; both were found by scratch scripts and neither is enforced. RFC 0040 §5
  put argument-level drift out of scope deliberately, so promoting it is an RFC, not a patch.
- **The extras suggestion in the failure message can be wrong.** `kms-azure` produces
  *"perhaps `forze_kms_azure`"* where the answer is `forze_kms.azure`. It is labelled a
  suggestion and rule 2 refuses a wrong guess, so this is a rough edge rather than a defect —
  but the first thing a reader sees is a name that does not exist.
- **~~RFC 0042's evidence table cites the deleted 21-skill corpus.~~** Closed by D-013: the
  destinations were re-derived against the 43 reference files. The RFC's own links are left
  as written, per the rule that historical prose is not rewritten.
- **The doctrine map is now the thing that rots.** Nothing checks that a D1 unit's block is
  still a *worked example* rather than a bare import that happens to resolve; the distinction
  between D1 and D2 is enforced only by review.

---

# Unit 4 · Durable-store tenant resolution

Branch `feat/durable-tenant-resolution`. RFC 0046 in full — §5.1 the effective tenant,
§5.2 the worker surface, §5.3 the seal, §5.4 the wiring floor.

**Drift count: 0.** Four entries: two `OPEN` rows the RFC delegated (D-015, D-016) and two
unlisted decisions the plan needed and the document does not settle (D-017, D-018).

## D-015 — The control surface keeps the exact tenant match

- **Touches:** RFC 0046 §5.2 and decision row 9. `OPEN` — the row asks execution to decide
  whether the untagged allowance (`tenant_id IS NULL`) extends to `request_cancel`,
  `refuse_cancel` and `list_runs`, which today match the bound tenant exactly.
- **RFC said:** "making them consistent with §5.2 is defensible, and so is leaving the
  control surface strict. Whichever, the battery states it."
- **Found:** the two surfaces answer different questions. The worker verbs are reached with
  a run id the caller already holds, and the allowance exists there to stop an untagged run
  being stranded in a reclaim loop — a liveness argument. The control verbs are reached by
  an operator asking about runs it has *not* seen: `list_runs` enumerates, and
  `request_cancel` is documented at
  [`configs/durable.py`](../src/forze_postgres/execution/deps/configs/durable.py) as granting
  run control to anyone who can resolve the admin key. Extending the allowance there would
  put every untagged run into every bound operator's listing, which no failure mode requires.
- **Because:** the allowance is a liveness fix, and the control surface has no liveness
  problem — an untagged run nobody can cancel from a bound context is still cancellable from
  an unbound one, and still completes on its own.
- **Class:** `discovery` — the asymmetry only becomes a question once §5.2's predicate
  exists to be copied.
- **Consequence:** `request_cancel`, `refuse_cancel` and `list_runs` are untouched. The
  battery asserts the difference rather than leaving it to be inferred: an untagged run is
  completable under a binding and invisible to that binding's `list_runs`.
- **Proposed row (RFC 0046):** `LOCKED` — the untagged allowance is a worker-surface
  property. The control surface matches the tenant exactly, because widening an enumeration
  is a disclosure and widening a terminal write is a liveness fix.

## D-016 — The step journal gets a route group it does not need for enforcement

- **Touches:** RFC 0046 §5.4 and decision row 10. `OPEN`.
- **RFC said:** the group "adds no enforcement — but omitting it leaves one durable route
  invisible to a declared floor".
- **Found:** confirmed that the journal's key already carries the tenant
  ([`function_step.py`](../src/forze_mongo/adapters/durable/function_step.py), `_doc_id`;
  the Postgres journal's primary key does the same), so the group changes no runtime
  behaviour. What it changes is what `required_tenant_isolation` *means*: without the group,
  a deployment declaring `tagged` gets a tier derived from its other planes and is told
  nothing about a `durable_step` wired with `tenant_aware=False`.
- **Because:** the floor is a statement about the module's routes. A route the validator
  cannot see makes the statement narrower than it reads, and that gap is invisible at the
  call site — which is the failure this whole RFC is about.
- **Class:** `discovery`.
- **Consequence:** all three durable configs get groups. `durable_step` with
  `tenant_aware=False` under a declared `tagged` floor now fails at wiring, which is a
  deployment-visible change and is named in the changelog.
- **Proposed row (RFC 0046):** `ASSUMED` — a route joins the wiring floor because the floor
  describes the module, not because the route needs the check.

## D-017 — §5.1's table does not hold for a tenant-aware store

- **Touches:** RFC 0046 §5.1, specifically the table's last row ("unbound + requested B →
  **B**, and the relation now resolves under B"). Unlisted: the interaction between
  `_effective_tenant` and `tenant_aware=True` appears nowhere in the document.
- **RFC said:** the table presents five cases as total.
- **Found:** they are not. `_effective_tenant` reads the binding through
  `TenancyMixin._tenant_id_for_resolve()`
  ([`mixins.py:43-60`](../src/forze/application/contracts/tenancy/mixins.py)), which on a
  `tenant_aware=True` store with nothing bound **raises** `authentication` /
  `tenant_required` before any comparison happens. So on such a store the last row is
  unreachable: `enqueue(tenant_id=B)` unbound raises rather than resolving under B.
- **Because:** the table was written about the *explicit-versus-bound* question and did not
  account for the mixin's pre-existing fail-closed read, which fires first.
- **Class:** `spec-gap` — knowable from the document plus the mixin, and found by walking
  the five rows against the real helper before writing it.
- **Consequence:** fail-closed wins, and the helper is written so that it does: it calls
  `_tenant_id_for_resolve()` first and never catches. §5.1's last row is true of stores that
  are not `tenant_aware`, which is every durable store a cross-tenant deployment can use
  (§3: `tenant_aware=True` on `durable_run` is incompatible with unbound recovery). The
  battery pins the raise so the narrower claim is checked rather than assumed.
- **Proposed row (RFC 0046):** `LOCKED` — a `tenant_aware` store refuses an unbound call
  before it considers an explicitly passed tenant. The fail-closed read is the mixin's
  canonical contract and this RFC does not carve an exception into it.

## D-018 — The schedule store gets no untagged allowance, and the asymmetry is deliberate

- **Touches:** RFC 0046 §5.2, which specifies the `tenant_id IS NULL` arm for the run
  store's worker surface and says nothing about the schedule store. Unlisted.
- **RFC said:** nothing. §5.1 covers `put`; the other schedule verbs are out of its frame.
- **Found:** the schedule store has no tenant *predicate* to widen — `advance`, `load` and
  `delete` scope the **id** (`scope_tenant_key(schedule_id, bound)`), so tenancy is expressed
  in the key rather than in a filter. An untagged schedule is therefore stored under
  `:{schedule_id}` and is unreachable from a bound caller, which looks like the stranding
  §5.2 exists to prevent.
- **Because:** it is not the same failure. A run is claimed by a scanner and *must* reach a
  terminal state or it re-runs forever; a schedule that a bound caller cannot see simply
  does not fire for that caller, and still fires for the unbound one that registered it.
  Adding a fallback lookup would make `load` ambiguous — `:sid` and `A:sid` can both exist —
  and ambiguity in the key that `advance` compare-and-sets is how a schedule fires twice.
- **Class:** `spec-gap` — the asymmetry is derivable from the two stores' code without
  building anything.
- **Consequence:** the schedule store keeps exact id scoping. Only `put` changes, per §5.1.
  The battery states the difference so a later reader does not "fix" it into the run store's
  shape.
- **Proposed row (RFC 0046):** `ASSUMED` — where tenancy lives in the key rather than in a
  predicate, there is no untagged allowance: a fallback lookup trades a liveness gap for an
  ambiguous key, and the compare-and-set that makes firing exactly-once depends on that key
  being exact.

## D-019 — The rule lives in a free function; the mixin method delegates to it

- **Touches:** RFC 0046 §5.1 and decision row 6, which locates `_effective_tenant` on
  `TenancyMixin`. `ASSUMED`.
- **RFC said:** one method on the mixin, shared by every adapter built on it.
- **Found:** the mock stores are not built on it. `MockDurableRunStore` and
  `MockDurableScheduleStore` carry their own `tenant_provider` and a local `_bound_tenant`
  ([`run_store.py`](../src/forze_mock/adapters/durable/run_store.py)), and row 8 requires
  all three implementations to move together — so a method reachable only through the mixin
  would have left the oracle applying a second copy of the rule.
- **Because:** the design was written from the two relational stores, where the mixin is
  universal. The oracle is the one implementation that deliberately is not an adapter.
- **Class:** `spec-gap`.
- **Consequence:** the comparison is a module-level `effective_tenant(bound=…, requested=…)`
  in the same tenancy package, and `TenancyMixin._effective_tenant` is a one-line delegation
  that supplies the bound value. Row 6's placement decision is unchanged — the rule is still
  tenancy's, not durability's — and there is still exactly one implementation of it.
- **Proposed row (RFC 0046):** `ASSUMED` — a rule the mock must apply too is written as a
  free function that takes both values, with the mixin method as the adapter-side shorthand.

## D-020 — Only one of the two modules uses `TenancyRouteGroup`

- **Touches:** RFC 0046 §5.4 and decision row 7 ("the durable configs join the existing
  `TenancyRouteGroup` machinery unchanged, via a small helper"). `ASSUMED`.
- **RFC said:** one shared helper lifting a scalar config into a one-entry route map, used by
  both modules.
- **Found:** `PostgresDepsModule` does not use `TenancyRouteGroup` at all. It appends
  `PostgresTenancyRouteSpec` values to a list and calls `validate_postgres_tenancy_wiring`
  ([`module.py`](../src/forze_postgres/execution/deps/module.py), the `rotating_credentials`
  block is the precedent for a single optional field). Only Mongo builds groups. A shared
  helper would therefore have had exactly one caller.
- **Because:** §5.4's snippet was written against the Mongo module and the RFC's §3 did not
  check the Postgres one, which reads the same from the outside — both take
  `required_tenant_isolation` and both fail with a `*_tenancy_validation_failed` code.
- **Class:** `spec-gap`.
- **Consequence:** each module follows its own idiom — three `TenancyRouteGroup`s and a local
  `_route` helper on Mongo, three `PostgresTenancyRouteSpec` appends beside
  `rotating_credentials` on Postgres. That required one unplanned edit outside both modules:
  `PostgresTenancyRouteKind` is a closed `Literal` and gains `durable_step`, `durable_run`
  and `durable_schedule`.
- **Proposed row (RFC 0046):** `ASSUMED` — a route joins each module's own validation idiom.
  There is no shared shape to extend: Postgres's route kinds are a closed `Literal` and
  Mongo's are free-form strings, and unifying them is its own change.

## D-021 — The worker verbs are pinned in the shared battery, not in the Postgres tier class

- **Touches:** RFC 0046 §6 ("the tagged-tier isolation class is extended … the worker verbs
  join it, and Mongo gets the mirror"). §6 is prose, not a graded row, so this is unlisted.
- **RFC said:** extend `TestTaggedTierRunControlIsolation` with the worker verbs.
- **Found:** the shared battery covers them against both engines already — `run_tenancy_scenario`
  runs over one static relation, which *is* the tagged tier, and both legs assert the same
  observables. Extending the Postgres class as well would have been a per-engine copy of a
  comparison the battery already makes against the oracle.
- **Because:** §6 was written before the battery scenario's shape was settled, and assumed the
  worker verbs would need a place the tagged tier already had.
- **Class:** `discovery`.
- **Consequence:** the engine-specific files carry only what the battery cannot: namespace
  *placement*, which is invisible over a static relation and therefore invisible to the
  battery. `TestTaggedTierRunControlIsolation` is untouched.
- **Proposed row (RFC 0046):** `ASSUMED` — a property observable over a static relation
  belongs in the shared battery; an engine's own file carries only what a shared relation
  cannot express.

## Audit findings — 2026-09-05

Adversarial pass over the whole branch (8 commits, 28 files, +1908/-71) after execution.
These are departures the executor did not notice while making them; the entries above are the
ones it did.

**F1 — the stored-tenant read was unproven (fixed).** Reverting `complete`'s
`_stored_tenant(run_id)` back to the binding passed all 25 durable integration tests on both
engines. Every fixture builds its store with `cipher=None`, and the read exists only for the
sealed case: an untagged run stays completable from any binding (§5.2), so sealing under the
binding writes ciphertext whose AAD names a tenant the row does not, and `load` — which
unseals with the column — can never open it. The run completes and its result is
unreadable. Both engines now carry
`test_an_untagged_run_completed_under_a_binding_still_decrypts`, verified red without the
read (`core.crypto.aead_auth_failed`) and green with it.

**F2 — both run stores still called their tenancy "Non-enforcing" (fixed).** True before this
branch, false after it; the sentence sat three lines above the predicate that contradicts it.
Both class docstrings now state the split by verb, and both schedule stores say why a
key-scoped tenancy has no untagged allowance.

**F3 — the tenant provider was declared twice (fixed).** Both conformance legs carried an
identical four-line `_provider`, for a scenario whose entire subject is two stores differing
only by that value. It is now `tenant_provider_for` beside the scenario.

Sabotage sweep, all killed: the mismatch refusal (4 legs red), the untagged arm (2 red),
the worker predicate (red), the relation resolution on both engines (2 red each), the
route-group registration (6 red), and — after F1 — the stored-tenant read (2 red).

**Residue.** `claim_abandoned` still matches the tenant exactly, so a bound scanner never
reclaims an untagged run; only an unbound one does. That follows D-015 and is unchanged by
this branch, but it means an untagged run in a deployment whose scanners are all bound is
recovered by nobody — worth a look when the control surface is next revisited.

## D-022 — Corrections to this unit's own record

Appended rather than edited, per the rule that an entry is never revised: what was written
stands, and what turned out to be true is written next to it.

- **Drift count: 0.** Seven entries, not the four the unit header claims — the header was
  written before the audit added D-019, D-020 and D-021, and the count line is revised by
  appending this one rather than by editing that one. Classes: three `discovery`, four
  `spec-gap`, no `drift`.
- **D-017's citation is stale.** It cites `mixins.py:43-60` for `_tenant_id_for_resolve()`.
  That range was correct when the entry was written and stopped being correct in the same
  branch: inserting `effective_tenant` above it moved the function to
  [`mixins.py:91`](../src/forze/application/contracts/tenancy/mixins.py), and lines 43-60 now
  cover `require_tenant_if_aware`. The claim the entry makes is unaffected — the fail-closed
  read happens first either way, and
  `tests/integration/test_forze_postgres/test_pg_durable_tenancy_integration.py::TestNamespacePlacement::test_a_tenant_aware_store_refuses_the_unbound_call_first`
  is the executable form of it.
- **A line number in a citation goes stale from the citing branch's own edits**, which is
  the general shape worth carrying forward: cite the symbol, and add a line only when the
  claim is about a specific line rather than about a function.

## D-023 — The kit method that calls the store needed the rule three times

Appended after review, which found what the audit did not: three defects, all in
`DurableScheduler.ensure_schedule` and none in the stores this unit's design is about.

- **Touches:** RFC 0046 §5.1 (the effective-tenant rule) and D-018, which recorded that the
  schedule store's tenancy lives in its *key* rather than in a predicate.
- **Found:** `ensure_schedule` reads, returns early if nothing changed, and otherwise
  writes. (1) Reading unbound while writing for a named tenant looked up a key the write
  never used, so it re-put on every call and reset `next_fire_at` — the schedule skipped its
  own due fire, silently. (2) Binding the named tenant to make both halves agree replaced an
  existing binding, so the store's contradiction check compared a tenant against itself and
  asking for a tenant became a way to write as it. (3) Settling it at the write left the
  early return unchecked, handing back the *bound* tenant's schedule as the answer to a
  question about another one.
- **Because:** D-018 is what makes this method fragile. Where tenancy is a predicate the
  store applies it on every path; where it is *in the key*, a caller that composes the key
  twice — once to read, once to write — has to get the same tenant both times, and every
  exit needs the rule independently.
- **Class:** `spec-gap`. The RFC scoped its callers as "the shipped paths never take the
  split" and stopped there; it never asked which callers *compose the key twice*.
- **Consequence:** fixed in 2c1bef933, 79fbfad02 and 5807e5406; the rule is now settled
  before the read by calling `effective_tenant`, with the stores still enforcing it. The
  general shape: **settle identity before the read in a read-then-write helper, and test
  every exit — the create path and the no-op path are different tests.**
- **Proposed row (RFC 0046):** `ASSUMED` — where a store expresses tenancy in its key, any
  caller that both reads and writes must settle the tenant once, before the read. Enforcing
  it only at the write leaves every early return unguarded.

---

# Unit 5 · RFC 0078 P0 — pickup probes

Branch `feat/rfc-0078-p0-probes`. RFC 0078 (routed DuckDB lake reads, Draft) §8 P0: every 🔎
in the RFC, run against `duckdb==1.5.6` with the `iceberg` build the core repository serves
for it (`890b78a9c`) and `httpfs` `4bc690d`, and against a vending stack P0 had to build
first (D-024). The stable facts are pinned in
[`test_lake_vending_probes.py`](../tests/integration/test_forze_duckdb/test_lake_vending_probes.py)
— 24 tests on one module-scoped stack that starts in about 30 s. Facts that take minutes to
show (D-028) and the memory footprint were measured with one-off scripts and live here only.

**Drift count: 0.** Seven entries: five `discovery`, two `spec-gap`. Nothing was built against
the RFC, so nothing could drift. Every entry is a fact that came back different from what the
RFC assumed or left open.

**Gate (§8 P0): items 1, 5 and 11a pass by hand, two of them with a caveat the RFC did not
expect.** Battery 1 passes outright. Battery 5 passes, but in the §3.4 profile the refusal comes
from public AWS, not from the store (D-027). Battery 11a passes for the catalog path. A
by-path read inside the revoked table still succeeds until the vended credential expires
(D-025).

**Confirmed, so no entry.** These 🔎s came back as the RFC expected:

- RustFS 1.0.0 honours STS `AssumeRole` session-policy downscoping, and so does the MinIO
  mirror (`RELEASE.2025-09-07`). A vended credential reads its own table and nothing else: not
  tenant B's prefix, not another table in A's own warehouse, and no bucket listing.
- §9 q2 / §3.5: credentials vended to a `select`-only principal are read-only. The store
  refuses `PUT` and `DELETE` from boto3, and it refuses the data-file `PUT` of a DuckDB `INSERT`.
- §3.4 step 4: `READ_ONLY` on the iceberg `ATTACH` is honoured. `duckdb_databases()` reports it,
  and writes fail with `InvalidInputException` before any request goes out.
- §9 q1: the REST catalog's traffic does not go through the filesystem layer. This covers the
  per-statement `LoadTable` and the OAuth2 token request. It survives
  `disabled_filesystems='LocalFileSystem,HTTPFileSystem'` set before or after `ATTACH`. It
  also survives the P2 profile (`allowed_directories` + `enable_external_access=false`) set
  before `CREATE SECRET`, with neither the catalog nor the IdP allow-listed. One ordering rule
  applies: `allowed_directories` must come first. Setting it afterwards raises
  `Cannot change allowed_directories when enable_external_access is disabled`.
- §3.2: every autocommit statement re-issues `LoadTable`, so a revocation reaches the
  catalog path at the next statement. With `MAX_TABLE_STALENESS '1 hour'`, the second
  statement is served from the cached load, and a revocation inside that window goes unseen.
  The reason §3.2 gives for never setting it holds.
- §2.3: the external file cache belongs to one `DatabaseInstance`. A second instance in the
  same process shows zero entries and goes to the network.
- §2.2 / §9 q4: idle RSS per `:memory:` instance with `httpfs` and `iceberg` loaded is about
  3.4–3.8 MiB, the same as a bare instance, because the extensions' code is shared. After
  attaching and running one read with the file cache off, it is about 7.1 MiB. Measured with
  `threads=2`, `memory_limit=1GB`, N=30–50, after `malloc_trim`.
- §4.3: in this build `cursor.execute()` returns a streaming result, and `fetchmany(n)` pulls
  only what it needs. The first 11 rows of a 4.8 s query arrived in 12 ms, with 0.2 MB held.
- §3.2: the catalog token refreshes with a non-empty `CLIENT_ID`. With an 8 s token lifespan,
  the next statement refreshed ahead of expiry and saw no 401.
- §3.2: duckdb-iceberg#1352 is still open. The bundled build carries the re-vend-on-expiry
  path (`refresh_info`) in its source, but it was not exercised live, because 11b runs nightly.
- Battery 11b: the shortest vended-credential life the chain produces is 900 s. Requests for
  1 s and for 30 s both came back as 900 s.
- The RFC's ✅ [probe] claims touched here all reproduce, with one nuance. A connect-time
  `enable_global_s3_configuration` is refused only under `autoload_known_extensions=false`,
  which §3.4 sets. With autoload on, connect loads `httpfs` itself and accepts the option.

## D-024 — RFC 0018 P3's vended-credential fixture does not exist; P0 built a minimal one

- **Touches:** RFC 0078 §7 ("extending RFC 0018 §7's fixture") and §8. P0's gate runs
  "against … the fixture", and P1 "needs RFC 0018 P3's vended-credential fixture".
- **RFC said:** the fixture is consumed, not specified: Lakekeeper with OpenFGA or Cedar, an
  OAuth2 IdP, and an STS-capable store.
- **Found:** RFC 0018 has not started. Nothing under `tests/` runs Lakekeeper, OpenFGA, Cedar
  or an OAuth2 IdP, and no fixture uses STS. P0 built
  [`tests/support/lakekeeper.py`](../tests/support/lakekeeper.py) from four parts:
  - Lakekeeper `v0.14.2` on `ghcr.io/morzecrew/postgres:18`.
  - OpenFGA `v1.22.0` with its in-memory datastore and no authn. The authorizer is real; only
    its storage is not.
  - Keycloak `26.8.1` in `start-dev`, with one confidential client per principal and an
    audience mapper for `lakekeeper`.
  - RustFS `1.0.0`, the store the repository already uses, chosen after a probe showed it
    honours session-policy downscoping.

  The fixture sets up two tenants, each with one warehouse and `select` on its own warehouse
  only. A third principal holds no grant. Each warehouse has one `gold.orders` table, seeded
  through the REST catalog by the operator.
- **Because:** the P0 gate cannot run by hand without a fixture, and three of the RFC's 🔎s can
  only be answered against a real catalog.
- **Class:** `spec-gap`. RFC 0018's status was knowable when RFC 0078 was written.
- **Consequence:** P1 inherits three choices.
  1. Addressing. Lakekeeper hands the storage profile's endpoint to the client as it is, and
     it checks the token issuer against the URL it discovered. So the store and the IdP each
     need one address that both the containers and the test process can reach: the Docker
     network's gateway IP plus the published port. That works on a Linux host and on CI
     runners, but not on Docker Desktop.
  2. `OAUTH2_SCOPE` is `profile`. Keycloak rejects unknown scopes with `invalid_scope`, and
     the realm defines no `lakekeeper` scope, so a mapper on each client supplies the
     audience. Leaving the option out does not help: duckdb-iceberg then sends its own
     default, `PRINCIPAL_ROLE:ALL` (a Polaris role), and Keycloak refuses that at
     `CREATE SECRET`. So `LakeTenantCatalog.oauth2_scope=None` (§2.1) cannot mean "send no
     scope". It can only mean "send duckdb's default".
  3. OpenFGA keeps its store in memory, so a restarted container loses every grant. The
     fixture lives for one test module, so this never shows.
- **Proposed row (RFC 0078):** `ASSUMED` — P1's battery runs on `tests/support/lakekeeper.py`
  until RFC 0018 P3 ships its fixture, then moves onto that one. The gateway-IP addressing is a
  property of the fixture, not of a deployment. `oauth2_scope` is required, not optional,
  because a missing scope sends duckdb-iceberg's Polaris default.

## D-025 — Vended secrets outlive their statement, so revocation does not reach a by-path read

- **Touches:** RFC 0078 §3.2: the 🔎 that vended secrets are "scoped to the transaction and
  discarded after it", and the consequence "Revocation takes effect at the next statement,
  without eviction". Also §2.4's last bullet, decision 14, and battery 11a.
- **RFC said:** each statement starts from a fresh `LoadTable`, and the previous statement's
  credentials are gone.
- **Found:** half of that holds. Every autocommit statement does re-issue `LoadTable`. But the
  S3 secret it vends is an ordinary temporary catalog entry. It is named
  `__internal_ic_<table>__<schema>__<name>__<txid>_…` and scoped to the table location. The
  secret is kept when the statement's transaction commits, and dropped only when the
  transaction rolls back:
  - A fully consumed result commits. That includes `fetchall`, and a `fetchmany(n)` that
    exhausts the stream, which is what the shell's cap+1 probe does on any result inside the cap.
  - A stream closed before it is exhausted rolls back, and so does an explicit `ROLLBACK`. Either
    one discards the secret.

  In normal operation the instance therefore gains one secret per statement per table: three
  statements leave three secrets. After A's grant is revoked, the next catalog statement is
  refused (`CatalogException`, D-029). But in the same instance,
  `read_parquet('s3://lake/tenant-a/<table>/data/…')` still returns rows: a real request,
  signed with a leftover secret and answered 200. The window lasts as long as the vended
  credential: 3600 s by default, 900 s at the floor (unit header).
- **Because:** duckdb-iceberg names the secret per transaction but never drops it. The
  maintainer's description in #1352 matches only the rollback case.
- **Class:** `discovery`.
- **Consequence:** two effects follow.
  - The secret list grows without bound in a long-lived tenant instance. It grows slowly, but it
    has no ceiling.
  - Revocation is total for the catalog path only. A statement that names an `s3://` path
    inside a table A could read keeps working until the credential expires. This is not a
    cross-tenant hole: the leftover secret is scoped to A's own table, and a trusted compiler
    never emits paths.

  The fix is cheap and was probed. `DROP TEMPORARY SECRET "<name>"` still works after
  `lock_configuration=true`, so the client can drop every `__internal_ic_%` secret after each
  statement. The same probe shows that `lock_configuration` does not cover secret DDL; only
  classification stops a caller from issuing it. Battery 11a should assert both legs, and
  `test_lake_vending_probes.py` pins today's behaviour.
- **Proposed row (RFC 0078):** `ASSUMED` — after every statement, `run_dynamic` drops the
  vended `__internal_ic_%` secrets. Revocation then reaches by-path reads at the next
  statement, and the instance never holds more than one statement's credentials. This
  overrides §3.2's "discarded after it", which stays as written.

## D-026 — A namespace the session found missing stays missing for the instance's life

- **Touches:** RFC 0078 §2.4, which forces eviction "on … a grant revocation the app learns
  about" and says "Revocation does not depend on eviction". Unlisted: how a restored grant, or a
  namespace created later, looks to a live instance.
- **RFC said:** nothing. The RFC treats the catalog as re-read on every statement.
- **Found:** after a 404, the attached iceberg catalog caches the namespace as absent. A session
  that saw the 404 keeps refusing with `schema "gold" does not exist`, and sends no HTTP
  request at all. That stays true after A's grant is restored. It also holds for a namespace
  created after the session first asked for it. A fresh instance sees the change at once.
  Tables behave differently: a table created later, inside a namespace the session already
  resolved, is visible to the next statement.
- **Because:** duckdb-iceberg loads the schema set once per attached catalog, but re-reads the
  table set on every lookup.
- **Class:** `discovery`.
- **Consequence:** the failure is closed, so confinement is not at risk. The problem is
  operational. A grant or namespace change reaches a tenant only after `evict_tenant` or a
  `fingerprint_ttl` rotation, and a transient 404 sticks.
- **Proposed row (RFC 0078):** `ASSUMED` — every grant restoration or namespace creation is
  followed by `evict_tenant(tenant_id)`. The routed client documents the rule, and battery 13
  asserts that a rebuilt instance sees the change.

## D-027 — With step 2, an unmatched `s3://` path goes to public AWS, unsigned — not to the store

- **Touches:** RFC 0078 §3.3, which says "the request goes out unsigned" and "The last link is
  outside DuckDB: the store must refuse unsigned requests". Also §3.4's P2 paragraph, §8's P2
  bullet, decision 8, and battery 5.
- **RFC said:** after `SET enable_global_s3_configuration=false`, an unmatched read goes out
  unsigned, and a store that refuses anonymous access closes it.
- **Found:** the first half reproduces. With the store's root key in `AWS_*`, no request is
  signed with it. But "out" means the default AWS endpoint. With global configuration off, the
  `s3_endpoint` setting is ignored as well. So tenant B's paths, named from A's session, went to
  `https://lake.s3.amazonaws.com/tenant-b/…`, and AWS refused them. The fixture's store never
  saw those requests, so the store refusal §3.3 relies on was never exercised. The requests
  carried the bucket name and B's path names onto the public internet.

  The leak is real, and step 2 does close it. Without step 2, and with `s3_endpoint` pointed at
  the store as an operator's environment would set it, the same read succeeds, signed with the
  root key. The P2 profile is stronger again: `allowed_directories=['s3://lake/tenant-a/']`, set
  before `enable_external_access=false`, refuses the same reads inside the engine with a
  `PermissionException` and sends no request. §9 q1 resolved in that profile's favour (unit header).
- **Because:** the RFC's probe stood a local listener in for S3. A listener cannot show where an
  unmatched path is sent once the endpoint setting is ignored.
- **Class:** `spec-gap`.
- **Consequence:** in the §3.4 profile, the outside control for this row is the network egress
  policy, not the store. A deployment without one sends tenant path names to AWS. If a public
  bucket with the same name exists there, the read returns someone else's objects. The test
  keeps this leg offline with a local `http_proxy` that refuses every request, and asserts that
  the `CONNECT` target is the AWS host.
- **Proposed row (RFC 0078):** `ASSUMED` — P1 adopts the allowlist profile instead of leaving it
  to P2. It sets `allowed_directories` to the tenant's warehouse prefix and then
  `enable_external_access=false`, both before `CREATE SECRET`. `disabled_filesystems` stays as a
  second layer, and step 8 reads back both settings. This overrides §3.4's "not the P1 default"
  and §8's P2 bullet, which stay as written.

## D-028 — Neither `http_timeout` nor `cursor.interrupt()` bounds a hung catalog or store request

- **Touches:** RFC 0078 §4.3's timeout cell ("A blocking HTTP read is bounded by
  `http_timeout` (whether interrupt cuts it short is 🔎) … Worst case ≈ timeout +
  `http_timeout`"). Also §3.4 step 6, decision 10, decision 14's formula, and battery 12's
  timeout case.
- **RFC said:** step 6 sets `http_timeout` no higher than the route ceiling, so a hung read
  ends by then even if interrupt cannot cut it.
- **Found:** pausing the store or the catalog container mid-session makes the next statement
  hang for **120.5 s**. It then fails with `IOException: … Timeout was reached`. That happens
  with `SET http_timeout=2; SET http_retries=0` applied after `ATTACH`, where step 6 puts it,
  and again before `CREATE SECRET`. 120.5 s is httpfs's default: 30 s × (1 + 3 retries).

  Calling `cursor.interrupt()` one second in changes nothing. The statement returns 119.5 s
  later with the same `IOException`, not `InterruptException`. A CPU-bound statement stops at
  once on interrupt, so interrupt itself works, just not inside a blocking HTTP call.

  The settings do take effect elsewhere. A plain `TYPE s3` secret honours them, but only when
  they are set before the secret is created; an `http://` read honours them too. The iceberg
  extension's catalog requests and vended secrets never pick them up.
- **Because:** the iceberg path builds its HTTP parameters without the session's
  `http_timeout`/`http_retries`, and neither the iceberg secret nor `ATTACH` exposes a timeout.
- **Class:** `discovery`.
- **Consequence:** the honest worst case for one hung request is about 120 s, and a statement
  that makes several requests in sequence can take longer. The caller sees the timeout late as
  well: after interrupting, `DuckDbClient.__submit` awaits the worker before it raises
  (`client.py:276`), so `dynamic_read_timeout` lands about 120 s after the statement started,
  not at `statement_timeout`. Each hung tenant holds an executor thread and a slot of
  `max_concurrent_queries_total` for that whole time. Decision 14's validity formula still
  holds at the default 3600 s, since 10 × (5 + 120) = 1250 s, but it fails at the 900 s floor.
- **Proposed row (RFC 0078):** `OPEN` — choose one of three options:
  - (a) state the ~120 s bound in the capability row, and size `max_concurrent_queries_total`
    for it;
  - (b) get the iceberg extension to honour `http_timeout` upstream before P1 ships;
  - (c) move the engine out of process (RFC 0021).

  Until one is chosen, step 6 bounds nothing on this path, and the §4.3 cell overstates the
  guarantee.

## D-029 — Catalog refusals arrive as the bare `duckdb.Error`, and Lakekeeper never answers 403 to `LoadTable`

- **Touches:** RFC 0078 §4.5: the row that maps "`HTTPException` 401/403 from the store or the
  catalog" to `dynamic_read_permission_denied`, the row that defers `IOException` to
  infrastructure, and the 🔎 on how a Lakekeeper 403 or 404 on `LoadTable` surfaces. Also
  battery 16.
- **RFC said:** a catalog refusal surfaces as `CatalogException`, `HTTPException` or
  `IOException`.
- **Found:** observed with Lakekeeper v0.14.2 under OpenFGA. Every class below is in `duckdb`:

  | Refusal | Lakekeeper answers | DuckDB raises |
  |---|---|---|
  | `ATTACH` by a principal with no grant, or of another tenant's warehouse | 404 `NoSuchWarehouseException` on `/v1/config` | `Error` itself, not a subclass; the message carries `NotFound_404` |
  | `ATTACH` with a wrong client secret | Keycloak 401 | `Error`, `Unauthorized_401` |
  | the next statement after a revocation | 404 on `LoadTable`, then 404 on the namespace | `CatalogException` ("schema … does not exist") |
  | a `describe`-only principal | **200** on `LoadTable`, with metadata and no credentials | `Error`, "No region was provided via the vended credentials" |
  | `CREATE TABLE` by a `select`-only principal | 403 | `Error`, `Forbidden_403` in the message |
  | `INSERT` by a `select`-only principal | store 403 on the data-file `PUT` | `HTTPException` |
  | a hung catalog or store (D-028) | none | `IOException` |

  No probe produced a 403 on `LoadTable`. Lakekeeper hides what a principal cannot describe
  (404), and withholds credentials from what it cannot read (200 with none).
- **Because:** duckdb-iceberg raises its own catalog-request failures as the plain `Error`. And
  `HTTPException` is a subclass of `IOException`.
- **Class:** `discovery`.
- **Consequence:** three of the refusals the battery cares about fall under no §4.5 row.
  Mapping by class alone would send them to infrastructure, which is the one wrong answer.
  "Never rows" still holds, but a confinement refusal would be retried as if it were an outage.
  Because `HTTPException` is an `IOException`, the HTTP row must be matched before the
  infrastructure row. The `describe`-only case also shows that `describe` discloses table
  metadata, file paths included, to a principal who cannot read the data. That is Lakekeeper's
  model, and worth knowing when grants are handed out.
- **Proposed row (RFC 0078):** `ASSUMED` — `_fetch_rows` maps the bare `duckdb.Error` by its
  message: `NotFound_404`, `Unauthorized_401`, `Forbidden_403` and "No region was provided via
  the vended credentials" all become `dynamic_read_permission_denied`. An `HTTPException` with
  401 or 403 is checked before the `IOException` row, and battery 16 pins the table above.

## D-030 — The 1.5.6 iceberg build has neither credential fix the RFC asked about

- **Touches:** RFC 0078 §3.2. One bullet says "The fix for the empty-`CLIENT_ID` case is
  duckdb-iceberg#1378 … The build that contains it is 🔎". Another asks whether the pinned
  build has #1536, the fix for #1390, and adds "Battery item 17 pins it either way". Also
  decision 6 and battery 17.
- **RFC said:** both builds are open questions for P0.
- **Found:** for v1.5.6 the core repository serves iceberg `890b78a9c` (2026-09-14). That is
  what `FORCE INSTALL` fetches today, and what is installed. #1378 was fixed by PR #1379,
  merged to `main` on 2026-09-11. #1390 was fixed by #1536, merged to `main` on 2026-10-10.
  Neither merge commit is an ancestor of `890b78a9c`, and neither is on the current head of
  `v1.5-variegata`. The source agrees: `CanRefreshUnlocked` still requires a non-empty
  `client_id`, and `GetVendedCredentials` still adds the table location to a nested
  credential's scope.

  Neither bug bites here. With a non-empty `CLIENT_ID`, the token refreshes (probed, unit
  header). The broadening needs two or more credentials for one table. Lakekeeper vends
  exactly one, and with one the build ignores the prefix and scopes the secret to the table
  location.
- **Because:** both fixes landed on `main` after the 1.5 line was cut, and neither was
  backported.
- **Class:** `discovery`.
- **Consequence:** two of the RFC's assumptions become hard requirements on this build.
  - `CLIENT_ID` must be non-empty. Otherwise the token never refreshes, and the instance fails
    at expiry with `Unauthorized_401`.
  - Battery 17 cannot be produced against Lakekeeper, which never returns nested credentials.
    It needs a catalog that does, or it waits for the DuckDB 2.0 re-probe.
- **Proposed row (RFC 0078):** `ASSUMED` — the routed client refuses an empty `client_id` at
  construction, as a configuration error. Battery 17 is deferred to the 2.0 bump, and the
  one-credential fact is pinned in its place
  (`test_a_vended_credential_reads_its_own_table_only_and_writes_nowhere`).

## D-031 — Corrections to this unit's own record

Appended rather than edited, per the rule that an entry is never revised. A review of the branch
raised these, and each was checked against the probes before it was written here.

- **D-025's "3600 s by default" has no source in this unit.** The 3600 s is Lakekeeper's
  default for `sts-token-validity-seconds`, from its storage-s3 docs, which RFC 0078 §3.2 also
  cites. The 900 s floor is this unit's own measurement (unit header).
- **D-026's two cases without a revocation are now pinned, not only probed.** Those are a
  namespace created after a miss, and a table created later.
  `test_a_namespace_created_after_a_miss_stays_missing_but_a_new_table_appears` covers both.
- **D-028's arithmetic was off.** 30 s × 4 attempts is 120 s, not 120.5 s. The observed
  120.5 s is about 120 s plus retry waits, and I did not break those waits down. On a plain
  `TYPE s3` secret I counted the attempts: four connections reached the blackhole listener. On
  the iceberg path I did not count them, so "four attempts of 30 s" there is inferred from the
  total.
- **D-029's describe-only row.** The test no longer asserts the "No region was provided"
  message, which depends on `AWS_REGION` being unset. With a region set, the scan carries on
  unsigned to the default AWS endpoint (D-027), so the test still unsets it. The class
  assertion, the bare `Error`, stays.

  A review proposed mapping that message to a configuration error rather than
  `dynamic_read_permission_denied`. The row stays as proposed, because D-032 shows the same
  message is what a revocation in progress looks like under OpenFGA caching. The message is
  ambiguous, though: a warehouse with no region and no STS produces it too. So the mapping must
  carry the message into the error details, where a misconfigured profile stays diagnosable.
- **Two fixture claims were weaker than written.**
  - The fixture never installed the extensions. The module passed only because the user cache
    already held them. The fixture now installs them, and the module passes against an empty
    extension directory (30.4 s, including the downloads).
  - D-024 documented the gateway addressing but nothing detected a host that cannot use it. The
    stack now probes the gateway once and skips.
- **The cost, measured.** The header said "about 30 s". With images already pulled, three runs
  measured 18.2–19.0 s of stack setup and 24.5–25.2 s for the whole module (26 tests). The
  duckdb CI shard already pulls RustFS. On a cold runner it would add these pulls, compressed:
  Lakekeeper 76 MB, OpenFGA 28 MB, Keycloak 265 MB and Postgres 195 MB, about 0.56 GB in all.
  The module stays in the duckdb shard, which runs alone on its own runner with a 30-minute
  budget.
- **The header's "24 tests" is the count before review.** The fixes above added two tests,
  the version pin and the pin for D-026's two cases, so the module holds 26. Every count
  in this entry is the module's, at 26.
- **D-027's "step 2 does close it" overstates step 2.** What step 2 closes is the signed read:
  no request carries the ambient key, so the read fails. It does not stop the request leaving.
  Unsigned, it still carries the bucket name and tenant path names to public AWS. Only the
  network egress policy or the allowlist profile D-027 proposes keeps those names in.
- **Drift count: 0.** The unit holds nine entries, not seven: D-031 and D-032 were appended
  after the header. Classes: six `discovery`, two `spec-gap`, plus this record.

## D-032 — With OpenFGA's check cache on, a revocation lands about 10 s late

- **Touches:** RFC 0078 §3.2 ("Revocation takes effect at the next statement, without
  eviction") and battery 11a. Unlisted: the authorizer's own caching.
- **RFC said:** the next statement re-loads the table with the principal's current grants.
- **Found:** that holds only while OpenFGA answers every check fresh. Under OpenFGA, Lakekeeper
  keeps no authorization cache of its own: its docs say its user-assignment and role-ancestor
  caches are never populated there. OpenFGA does cache, and Lakekeeper's production guidance
  recommends turning that on, with `OPENFGA_CHECK_QUERY_CACHE_ENABLED`,
  `OPENFGA_CHECK_ITERATOR_CACHE_ENABLED` and `OPENFGA_CACHE_CONTROLLER_ENABLED`. Probed on this
  stack, three trials each, one statement every 0.25 s:
  - With the check-query cache on, the refusal came 10.0–10.2 s after the revoke, and 38–40
    statements were served in between. The cache's default TTL is 10 s.
  - With all three of the recommended settings on, the refusal came 8.0–8.5 s after the revoke,
    and 31–33 statements were served in between. The first refusal was sometimes a
    `CatalogException`. Other times it was the bare `Error` "No region was provided via the
    vended credentials": a half-expired cache let `LoadTable` answer without credentials.

  OpenFGA ships with all three off, and the fixture now pins them off. So the battery's "next
  statement" assertion holds for the fixture, not for every deployment.
- **Because:** OpenFGA caches `Check` results for `--check-query-cache-ttl`, 10 s by default,
  and Lakekeeper's docs say it sends most checks with `MINIMIZE_LATENCY` consistency.
- **Class:** `discovery`.
- **Consequence:** in a deployment that follows Lakekeeper's advice, the check-cache TTL bounds
  revocation, not the next statement. `evict_tenant` does not help, because the stale answer
  lives in OpenFGA, not in DuckDB.
- **Proposed row (RFC 0078):** `ASSUMED` — revocation latency is the longer of "the next
  statement" and the OpenFGA check-cache TTL. The deployment contract (§3.1) names the TTL.
  Battery 11a runs with caching off, and a second leg asserts the TTL bound with caching on.

---

# Unit 6 · RFC 0078 P1 — the routed read path

Branch `feat/rfc-0078-p1-routed-reads`, stacked on `feat/rfc-0078-p0-probes`. RFC 0078 §8 P1:
`RoutedDuckDbClient` (§2), the §3.4 sequence and its attestation, `run_dynamic` (§4.2),
`DuckDbDynamicReadAdapter` (§4), the wiring (§2.5), the taxonomy (§4.5), docs, and battery items
1–10 and 12–17. Same engine as Unit 5 (`duckdb==1.5.6`, iceberg `890b78a9c`), same stack
(`tests/support/lakekeeper.py`, reused unchanged).

**Working assumptions.** The author has not answered Unit 5 yet. Every `ASSUMED` row there is
taken as the design: `oauth2_scope` required (D-024), vended secrets dropped after each statement
(D-025), `evict_tenant` after a grant or namespace change (D-026), the allowlist profile in P1
(D-027), catalog refusals mapped by message with the message in the details (D-029 and D-031), an
empty `client_id` refused and battery 17 deferred (D-030), revocation at the next statement or
the authorizer's cache TTL (D-032). D-028 is `OPEN`. P1 works under option (a): the docs state the
~120 s bound for a hung request and size `max_concurrent_queries_total` from it. The DuckDbClient
early return is the last commit on the branch, on its own, so it can be dropped (D-042). D-047
widens D-025's drop from dynamic reads to every read, D-048 withdraws D-044's idle rule, and
D-049 sets what a failed drop does.

**Drift count: 0.** Seventeen entries, D-033 to D-049: seven `discovery`, ten `spec-gap`. Most
were forced by a probe result or by a sketch that did not fit the shipped code. Five were not.
D-039, D-042, D-043 and D-045 are design choices that follow from working assumption (a) of
D-028, and D-044 set out to close a concurrency gap in D-025's row; D-048 withdraws it, because
the gap does not exist. D-043 to D-046 came out of a review of the branch, D-047 and D-048 out
of P2's run of battery 11b, and D-049 out of a review of that fix, all before the branch was
published.

**Where each battery item lives.** The real leg is
[`test_lake_routed_reads.py`](../tests/integration/test_forze_duckdb/test_lake_routed_reads.py):
74 tests on one module-scoped stack (75 with the D-042 commit), about 29 s including the stack.
It starts its own stack rather than share the P0 module's, which costs one more stack start
(about 20 s) in the duckdb shard. Items 3–10, 12–14 and 16 are classes there, named by number. Item 1 is P0's
`TestFixtureSelfTest`, imported so it runs first against this module's stack. Item 2 is in the
unit suite (`test_duckdb_dynamic_read_wiring.py`, `test_duckdb_routed_client.py`). Item 17 is
deferred (D-030). Item 15 has no test of its own. Each §4.3 cell maps to the tests that exercise
it:

- read-only: `TestReadOnly`, all three legs;
- single statement: `TestClassification`;
- timeout: `TestShell.test_a_long_statement_times_out_within_its_bound` for a CPU-bound statement.
  The hung-request bound is D-028's measurement and is not pinned, because a pin takes two minutes;
- row cap: `TestShell`, together with P0's streaming probe;
- container: `TestDisjointTenants`, `TestCrossTenantThroughTheCatalog`, `TestCrossTenantByPath`;
- untrusted refused: the unit wiring tests.

The RFC 0015 shell battery runs mock ≡ DuckDB in
[`test_duckdb_dynamic_read_conformance.py`](../tests/unit/test_forze_duckdb/test_duckdb_dynamic_read_conformance.py).
It uses one in-process `:memory:` instance per tenant, each with an attached `lake` catalog,
because the battery seeds arbitrary tenants and a Lakekeeper warehouse cannot be made per check.
DuckDB joins the manifest's `dynamic_read` engines through that leg. The DST of §4.6 is
`test_the_pool_holds_under_perturbed_schedules`. It runs `run_simulation` with a PCT scheduler
over 20 seeds and a fake engine, covering eviction under a running statement, the guarded drain,
and a rotate-and-evict race. With guarded eviction sabotaged, all 20 seeds fail.

**Confirmed, so no entry.**

- The full hardened sequence with the allowlist profile attaches, attests and serves, and
  dropping the vended secrets under `lock_configuration` works from a cursor (D-025's probe was
  on the parent connection).
- `READ_ONLY` refuses `INSERT`, `UPDATE` and `DELETE` with `InvalidInputException` before any
  request. Without it, the store refuses the data-file `PUT` (`HTTPException` 403), and the
  catalog refuses `CREATE TABLE` with the bare `Error`, whose message carries `Forbidden_403`.
- `ATTACH` of a local file, `INSTALL`, `COPY TO` a local path, `read_text('/proc/self/environ')`
  and `https://` reads are all `PermissionException` in the locked session, and no file appears.
- A wrong client secret fails at `CREATE SECRET`, not at `ATTACH`: a bare `Error` carrying
  `Unauthorized_401`, raised while the instance is built.

## D-033 — A setting `SET` on a cursor stays on that cursor, so §3.4 runs as `SET GLOBAL`

- **Touches:** RFC 0078 §1 ("Every setting that matters is `GLOBAL` scope"), §3.3, and §3.4
  steps 2 and 6. Also decision 7 and battery 14.
- **RFC said:** a plain `SET` per instance, shared by every connection of the instance.
- **Found:** that is true of the engine's own global options (`threads`, `disabled_filesystems`,
  `lock_configuration`, `allowed_directories`, `enable_external_access`). It is not true of the
  `httpfs` options. Set without `GLOBAL`, on the parent connection or on a cursor,
  `enable_global_s3_configuration`, `s3_access_key_id`, `s3_secret_access_key`,
  `s3_session_token` and `http_timeout` change only that connection. A fresh cursor still reads
  `true`, `NULL` and `30`. `DuckDbClient` runs every statement on a fresh cursor, so the sequence
  as written would leave ambient S3 configuration on for every statement it serves. P0's probes
  ran their statements on the parent connection, where the session value applies, so none of
  them could see it.
- **Because:** DuckDB scopes an extension option set with the automatic scope to the session
  that set it.
- **Class:** `discovery`.
- **Consequence:** every hardening statement is `SET GLOBAL`. The attestation reads settings
  from a fresh cursor, which is the view a statement gets. Battery 14 has two cases that drop
  `GLOBAL` from step 2, and both are refused.
- **Proposed row (RFC 0078):** `ASSUMED` — §3.4 is issued as `SET GLOBAL`, and step 8 reads back
  from a fresh cursor. This overrides §1's sentence and §3.4's spelling, which stay as written.

## D-034 — `USE lake` fails on an attached Iceberg catalog; the route names its namespace

- **Touches:** RFC 0078 §4.2 step 1 (`USE lake`), §4.1 ("There is no `query_schema`"), §5.1, and
  decision 12.
- **RFC said:** the framework issues `USE lake`, and a plan's `gold.orders` then resolves in the
  tenant's warehouse.
- **Found:** `USE lake` raises `CatalogException: SET schema: No catalog + schema named "lake"
  found`, on a plain session and on a hardened one. `USE lake.gold` works, and after it both
  `gold.orders` and a bare `orders` resolve in the warehouse.
- **Because:** `USE <catalog>` selects the catalog's default schema, and an attached Iceberg
  catalog has none.
- **Class:** `discovery`.
- **Consequence:** `DuckDbDynamicReadConfig` gains a required `namespace`, and `run_dynamic`
  issues `USE lake.<namespace>` with each part quoted. Plans stay tenant-neutral. The namespace
  must exist in every tenant's warehouse. Where it does not, every statement on the route is
  `dynamic_read_statement_invalid`, and under D-026 the miss sticks until `evict_tenant`.
- **Proposed row (RFC 0078):** `ASSUMED` — a dynamic route names one namespace, issued as
  `USE lake.<namespace>`. This overrides §4.1's field list and §4.2 step 1, which stay as written.

## D-035 — Step 8 attests `disabled_filesystems` by effect and leaves `memory_limit` out

- **Touches:** RFC 0078 §3.4 step 8 ("`duckdb_settings()` has every value above") and battery 14.
- **RFC said:** read every value back from `duckdb_settings()`.
- **Found:** two of the values cannot be read back as set.
  - `disabled_filesystems` reads back empty from every connection while it is enforced.
  - `memory_limit` reads back reformatted: `1GB` comes back as `953.6 MiB`.

  Two smaller facts surfaced in battery 14.
  - `enable_http_metadata_cache` is off by default, so removing its step changes nothing the
    attestation can see.
  - With `allow_persistent_secrets` left on, `CREATE SECRET` reads `~/.duckdb/stored_secrets`,
    which the allowlist refuses. The session fails before it can attest anything
    (`PermissionException`, so `dynamic_read_permission_denied`).
- **Because:** DuckDB keeps the disabled set on the filesystem, not in the setting, and formats
  memory sizes for display.
- **Class:** `discovery`.
- **Consequence:** the attestation reads `read_text('/forze-attest')` and
  `read_text('http://forze-attest.invalid/')`, and requires the "… has been disabled"
  `PermissionException` for each. Neither does any I/O. `memory_limit` is not attested: it bounds
  resources, not reach. Battery 14 turns the metadata cache on rather than removing its step, and
  pins the persistent-secrets case separately. The attestation checks state, not steps.
- **Proposed row (RFC 0078):** `ASSUMED` — step 8 probes the disabled filesystems by effect and
  skips `memory_limit`. This overrides step 8's wording, which stays as written.

## D-036 — Fields and checks beyond §2.1's sketch

- **Touches:** RFC 0078 §2.1 (the `LakeTenantCatalog` and `RoutedDuckDbClient` sketches), §3.4
  (`extension_directory`, the `ATTACH` options), and D-030's "at construction".
- **RFC said:** the field lists in §2.1, an `ATTACH … URI …`, and (D-030) the empty `client_id`
  refused at construction.
- **Found:** the sketch omits what other rows require, and two spellings do not fit.
  - `LakeTenantCatalog.storage_prefix` is new and required. D-027's allowlist needs the
    tenant's prefix, and the prefix must be `s3://…/`: without the trailing slash it would also
    admit siblings that share the spelling (`duckdb_lake_catalog_invalid`).
  - `RoutedDuckDbClient.extension_directory` is new. §3.4 connects with one, and §2.1 has no
    field for it. `None` keeps DuckDB's default.
  - The `iceberg` extension's option is `ENDPOINT`, not `URI`.
  - The client is built long before any secret is read, so the empty `client_id` is refused when
    the tenant's secret is first resolved, as `duckdb_lake_client_id_empty` (configuration).
  - `http_timeout` must be a whole number of seconds, at least 1, because DuckDB takes seconds.
  - The catalog fields are captured at build alongside the secret, so they belong in the
    instance's fingerprint, as the routed base's rotation contract says. The structured base
    had no hook for facets outside the secret, so it gains `access_fingerprint_extra_parts`,
    the DSN base's hook under the same name, empty by default. A remapped catalog then
    rebuilds the instance after `evict_tenant` or a `fingerprint_ttl` refresh.
  - §4.2 puts `run_dynamic` on `DuckDbClientPort`. Adding a method to a public `Protocol`
    breaks every external implementation of it, so it lives on a sub-protocol,
    `DuckDbDynamicReadClientPort`, which the adapter requires.
- **Because:** the sketch predates D-024, D-027 and D-030, and was not checked against the
  extension's option names or the shipped base and port.
- **Class:** `spec-gap`.
- **Consequence:** none beyond the fields. `guarded` stays a field, as sketched, and `False` is
  refused with `duckdb_routed_client_unguarded`.
- **Proposed row (RFC 0078):** `ASSUMED` — the catalog carries `storage_prefix`, the client
  carries `extension_directory`, `ATTACH` uses `ENDPOINT`, the fingerprint covers the catalog,
  and `run_dynamic` is on a sub-protocol.

## D-037 — `duckdb_routed_client_static_credentials` has nothing to inspect

- **Touches:** RFC 0078 §2.1 ("A construction that smuggles them in through `engine` fails with
  `duckdb_routed_client_static_credentials`"), decision 6, and battery 2.
- **RFC said:** `engine` is a path static credentials could take, and construction refuses it.
- **Found:** `engine` is a `DuckDbConfig`: threads, memory limit, executor size, read-only. It
  carries no credential, statement or connect option. The connect options are an `initialize`
  argument that the routed client builds itself.
- **Because:** the sentence anticipated a config shape the shipped `DuckDbConfig` does not have.
- **Class:** `spec-gap`.
- **Consequence:** the code is not minted. The refusal is structural: passing `object_stores`,
  `sources`, `bootstrap_sql` or raw secret statements raises `TypeError`, and a unit test pins
  it. One path the RFC did not list stays open. `lock_configuration` does not cover secret DDL
  (D-025), so a statement could `CREATE SECRET` or `DROP SECRET lake_cat`. Only classification
  refuses those, and battery 6 pins both.
- **Proposed row (RFC 0078):** `ASSUMED` — the routed client has no static-credential surface,
  by construction, and no error code for one.

## D-038 — Taxonomy rows §4.5 and D-029 did not cover

- **Touches:** RFC 0078 §4.5, D-029's proposed row, and battery 16.
- **RFC said:** the class table in §4.5, plus D-029's message rows for the bare `duckdb.Error`.
- **Found:** the battery provokes refusals neither one maps.
  - `InvalidInputException` covers three different things. "attached in read-only mode" is a
    write, and the lock's "configuration has been locked" and "Displaying unredacted secrets is
    disabled" are confinement. A missing or excess `$parameter` is the caller's statement.
  - A revoked grant reaches the statement as `CatalogException` (`schema "gold" does not
    exist`), which D-029's table showed and its row did not map.
  - `ConversionException` quotes the value that failed, which can come out of a column.
  - The client's own timeout is an `infrastructure` error, which the adapter could not tell
    apart from any other.
  - A comment-only string holds zero statements.
  - A result with two columns of the same name (`SELECT a.id, b.id`) collapses into one key
    when a row becomes a mapping, and the first value is lost without a word.
  - A broken image fails while the instance is built. A missing `LOAD iceberg` or `LOAD httpfs`
    raises `InvalidInputException` or `CatalogException`, and a missing catalog secret raises
    the bare `Error`. Mapped like a statement's failure, the first two would blame the caller's
    statement for a deployment fault. The same is true of D-029's build-time refusals: an
    ungranted principal's `NotFound_404` and a wrong secret's `Unauthorized_401` arrive while
    §3.4 runs, before any statement.
- **Because:** these surfaced only once the adapter ran against the stack.
- **Class:** `spec-gap`.
- **Consequence:** the mapping follows these rules.
  - The read-only message becomes `dynamic_read_write_refused`. The two lock messages become
    `dynamic_read_permission_denied`. Any other `InvalidInputException` becomes
    `dynamic_read_statement_invalid`.
  - A revocation is `dynamic_read_statement_invalid`, indistinguishable from a typo. It is still
    never rows.
  - A conversion failure reports the class name only, as Postgres does for SQLSTATE class 22.
  - The client's timeout carries the code `duckdb_query_timeout`. That is a user-visible change
    to shipped code, recorded under `Changed`.
  - Zero statements is `dynamic_read_multi_statement`, by §4.2's "`len != 1`".
  - Duplicate column names are refused as `dynamic_read_statement_invalid`, naming them.
  - Anything a step of §3.4 raises before the attestation becomes
    `duckdb_session_setup_failed` (configuration), with the engine's message in the details,
    and the instance is closed. That covers the missing extensions and secret, and D-029's
    `NotFound_404` and `Unauthorized_401` at build time. It overrides D-029's row for
    refusals raised while an instance is built, which stays as written. The same refusals
    raised by a statement still map as D-029 says. Battery 14 and 16 pin it. Nothing is served
    either way.
  - Anything unmatched goes through `fallback_exception_mapper("DuckDB")` to `infrastructure`.
- **Proposed row (RFC 0078):** `ASSUMED` — §4.5 gains the rows above, and battery 16 pins them.

## D-039 — The process-wide semaphore is held by the worker, not by the caller's scope

- **Touches:** RFC 0078 §2.2 ("an `asyncio.Semaphore(max_concurrent_queries_total)` around every
  `client_scope` use") and decision 4.
- **RFC said:** the routed client wraps each scope in the semaphore.
- **Found:** under D-028 option (a) the caller returns at the statement timeout while the worker
  keeps running. A semaphore released with the caller's scope would let new statements start
  while hung workers still hold threads and memory.
- **Because:** the semaphore exists to bound the work, and the caller's lifetime no longer
  bounds the work.
- **Class:** `spec-gap`.
- **Consequence:** `DuckDbClient.initialize(admission=…)` takes a shared semaphore. A statement
  takes a slot before it is submitted with `executor.submit`, and the concurrent future's own
  done callback gives it back through `loop.call_soon_threadsafe`. So the slot is held until the
  thread returns, whether the caller waits, times out or is cancelled. A cancelled caller
  cancels only asyncio's wrapper, which settles before the thread does. A statement cancelled
  while still queued gives its slot back at once, since it never runs. The routed client passes
  one semaphore to every instance, so instance creation counts against the bound too.
- **Proposed row (RFC 0078):** `ASSUMED` — the bound is held by the statement's worker. This
  overrides §2.2's placement, which stays as written.

## D-040 — After the D-025 drop, a by-path read inside the tenant's prefix goes to public AWS

- **Touches:** RFC 0078 §3.3, §3.5's "no cross-tenant read by object path" row, D-025 and D-027.
- **RFC said:** nothing about own-prefix paths once the vended secrets are gone.
- **Found:** with the secrets dropped after each statement, a statement that names an `s3://`
  path inside the tenant's own table matches no secret. The allowlist admits the prefix. With
  global S3 configuration off the endpoint is ignored, so the read goes unsigned to
  `https://lake.s3.amazonaws.com/…`, which answered 403.
- **Because:** D-027's mechanism, reached from the tenant's own prefix instead of another's.
- **Class:** `discovery`.
- **Consequence:** this is not a cross-tenant read, and a trusted compiler never emits paths.
  But the bucket name and the tenant's own path names reach the public internet, and only the
  network egress policy stops that. The DuckDB docs page lists it under the deployment's
  controls. No code changed.
- **Proposed row (RFC 0078):** `ASSUMED` — the deployment contract (§3.1) requires an egress
  policy that admits only the catalog, the IdP and the store.

## D-041 — Battery items adapted to the P0 findings

- **Touches:** RFC 0078 §7 items 4, 5, 7, 10 and 12.
- **RFC said:** the items as written.
- **Found:** five items could not run as written on this stack.
  - Item 4 says A "names B's namespace". Both warehouses hold `gold`, so a namespace name
    cannot point at B. The test names a catalog and a namespace that do not resolve, and
    attaches B's warehouse with classification stubbed (`NotFound_404`).
  - Item 5's listener variant becomes DuckDB's own HTTP log: zero requests. The allowlist
    refuses B's paths before any I/O, so no request could be signed with the ambient key.
  - Item 7's second leg removes the allowlist pair as well as step 5, since D-027 made the
    allowlist a second refusal. The process control stands in as a directory this process
    cannot write. The test skips as root.
  - Item 10's stubbed leg meets the `READ_ONLY` attach first, which P0 adopted. A third leg
    removes `READ_ONLY` too. The store refuses `INSERT`, `UPDATE` and `DELETE`, the catalog
    refuses `CREATE TABLE`, and CTAS stops at the disabled local filesystem.
  - Item 12's timeout bound holds for a CPU-bound statement. A hung request is D-028's case.
- **Because:** D-027, D-028 and P0's `READ_ONLY` finding changed what each layer refuses first.
- **Class:** `spec-gap`.
- **Consequence:** each item still removes one layer and asserts the next one refuses.
- **Proposed row (RFC 0078):** `ASSUMED` — §7 items 4, 5, 7, 10 and 12 read as adapted above.

## D-042 — `DuckDbClient` returns the timeout without waiting for the worker

- **Touches:** RFC 0078 §4.3's timeout cell ("the executor thread is held until DuckDB unwinds"),
  D-028 option (a), and battery 12.
- **RFC said:** the caller learns of the timeout when the worker returns, about 120 s late for a
  hung request (D-028).
- **Found:** nothing new. This is the change D-028's consequence asked about. On timeout,
  `__submit` interrupts the cursor and raises at once. The worker keeps its executor thread and
  its admission slot (D-039) until DuckDB unwinds, and the late result is consumed so asyncio
  does not report it.
- **Because:** working assumption (a). The author has not chosen.
- **Class:** `spec-gap`.
- **Consequence:** the caller sees `dynamic_read_timeout` at the statement timeout. The test,
  `test_duckdb_client_hung_request.py`, stands a local socket that never answers in for a hung
  catalog: a plain `http://` read the interrupt cannot cut short. It sits with the integration
  tests because it needs `httpfs`, not Docker. `DuckDbClient.close()` still waits for the
  worker; the routed client runs that close in the background (D-043). This is the branch's last
  commit, with its own test and changelog line, so it can be dropped alone.
- **Proposed row (RFC 0078):** `OPEN` — keep the early return if D-028 resolves to (a), and
  drop the commit otherwise.

## D-043 — An evicted tenant instance closes in the background

- **Touches:** RFC 0078 §2.4 ("closes after its last in-flight statement. Close is the existing
  `DuckDbClient.close`") and decision 4.
- **RFC said:** the guarded drain closes the instance with `DuckDbClient.close`.
- **Found:** the pool awaits that close in the caller's path. The last scope to leave a
  draining instance awaits it, and so does an overflow eviction inside another tenant's first
  `client_scope`. `DuckDbClient.close` waits for every worker, and a worker stuck on a hung
  request takes about 120 s (D-028). So a timed-out caller, or a cancelled one, waits after all
  when it leaves the scope, and an unrelated tenant's first call stalls behind the eviction.
- **Because:** the shared pool treats dispose as cheap, and DuckDB's close is not cheap while a
  worker is stuck.
- **Class:** `spec-gap`.
- **Consequence:** `DuckDbClient.close` keeps waiting, which is the analytics contract. The
  routed base gains a `_dispose_client` hook whose default is the old close, so every other
  integration is unchanged. `RoutedDuckDbClient` overrides it to start the close as a tracked
  background task, and `RoutedDuckDbClient.close` waits for every outstanding teardown. A close
  that fails is logged. Each hung teardown parks one thread of the loop's default executor,
  because `DuckDbClient.close` shuts its executor down through `asyncio.to_thread`. A burst of
  evictions of hung instances can therefore exhaust that executor.
- **Proposed row (RFC 0078):** `ASSUMED` — the routed client disposes an instance in the
  background and drains the teardowns on close.

## D-044 — Vended secrets are dropped only when no statement is running on the instance

- **Touches:** D-025's proposed row ("after every statement, `run_dynamic` drops the vended
  `__internal_ic_%` secrets") and §2.2's "max_concurrent_queries" per instance.
- **RFC said:** D-025 drops after every statement.
- **Found:** an instance runs up to `engine.max_concurrent_queries` statements at once. Dropping
  every `__internal_ic_` secret when one statement ends can drop the secret another statement
  was just vended, while that statement is still reading with it.
- **Because:** the drop matches by prefix, not by the statement that was vended the secret, and
  DuckDB exposes no link between the two.
- **Class:** `spec-gap`.
- **Consequence:** each instance counts its running dynamic statements under a lock. A statement
  increments the count before it opens its cursor. It decrements the count when it ends, and
  drops the secrets if the count reaches zero, still under the lock, so no statement can start
  between the two. Under sustained concurrent load the instance may never be idle. The by-path
  revocation window of D-025 then extends to the next idle moment, still bounded by the vended
  credential's STS validity.
- **Proposed row (RFC 0078):** `ASSUMED` — vended secrets are dropped when the instance's last
  running statement ends. This refines D-025's row, which stays as written.

## D-045 — One deadline covers the wait for a slot and the statement

- **Touches:** RFC 0078 §2.2 (the process-wide semaphore), §4.3's timeout cell, and decision 10.
- **RFC said:** the timeout is the statement's, enforced by interrupt.
- **Found:** a statement waited for its admission slot before its timeout started. With every
  slot held by hung workers (D-039, D-028), a caller could wait without bound for a slot.
- **Because:** the semaphore was added in front of an executor whose timeout covered only the
  work.
- **Class:** `spec-gap`.
- **Consequence:** `__submit` computes one deadline from the statement's timeout. The wait for a
  slot runs under `asyncio.timeout_at` of that deadline, and running out raises the same
  `duckdb_query_timeout`, so the adapter reports `dynamic_read_timeout`. The statement gets
  whatever is left. A statement without a timeout still waits as long as it takes.
- **Proposed row (RFC 0078):** `ASSUMED` — a statement's timeout covers its wait for admission.

## D-046 — A timed-out statement still queued was never stopped, and one interrupt is not enough

- **Touches:** RFC 0078 §4.3's timeout cell ("client-side `cursor.interrupt()`, cooperative") and
  battery 12.
- **RFC said:** the client interrupts the statement's cursor when the timeout fires.
- **Found:** two gaps.
  - A statement still queued in the instance's executor has no cursor when its timeout fires.
    It was not interrupted, and it ran later without a bound while holding a slot.
  - DuckDB drops an interrupt that arrives before its statement starts. A probe interrupted a
    fresh cursor and then ran a 10 s query on it, and the query ran to the end. So a worker that
    has published its cursor but not yet begun executing misses a single interrupt.
- **Because:** the first is how `run_in_executor` works. The second is DuckDB's: each query
  clears the interrupt flag when it starts.
- **Class:** `discovery`.
- **Consequence:** on timeout the client cancels the executor future, which dequeues a statement
  that never started. It sets an `expired` flag before reading the cursor, and each worker
  checks that flag right after publishing its cursor, raising before it executes. Under the GIL
  either the caller sees the cursor or the worker sees the flag. The caller then interrupts
  again every 100 ms until the worker returns, which closes the window between the worker's
  check and the start of its query. A test holds the worker in that window for 300 ms and
  checks that the statement still stops.
- **Proposed row (RFC 0078):** `ASSUMED` — a timeout dequeues a queued statement and repeats
  the interrupt until the worker returns.

## D-047 — An analytics read kept its vended secret, and once expired it broke the table

- **Touches:** D-025's proposed row ("after every statement, `run_dynamic` drops the vended
  `__internal_ic_%` secrets"), RFC 0078 §2.5's "Named-query analytics routes keep working on the
  routed client", §3.2, and battery 11b, which P2 runs (Unit 7).
- **RFC said:** every statement starts from a fresh `LoadTable`, so an expired credential is
  never reused. D-025 added the drop to the dynamic path only.
- **Found:** P2's first real run of battery 11b, before this branch was published, found it.
  An analytics read on the routed client (`run_query`) kept the secret it was vended,
  as D-025 describes for any committed statement. After that credential expired, the next
  analytics read of the same table on the same instance loaded the table again and was vended a
  fresh secret, then signed its store requests with the old one. It failed with
  `HTTPException` "HTTP 400 Bad Request … InvalidRequest: check key failed", and so did every
  read after it. Only the old secret was left afterwards: the failed statement rolled back and
  took the fresh one with it. A dynamic read on the same instance succeeded, because its drop
  had left no old secret to choose. A plain session that kept its secret did not fail with the
  external file cache on, probably because its read never reached the store. With the cache
  off, it fails the same way (11b's kept-secret leg, Unit 7).
- **Because:** the engine picks between two secrets of the same scope without regard to
  expiry, and here it picked the older one. duckdb-iceberg#1352 reports the same symptom.
- **Class:** `discovery`. It shows only after a credential expires, 900 s at the store's floor.
- **Consequence:** with the routed client as first built, an instance's analytics reads of a
  table stopped working one credential lifetime after the first of them, until `evict_tenant`.
  The fix is the drop D-025 proposed, on every read: `DuckDbClient.run_query` now drops the
  vended secrets after each statement, as `run_dynamic` does. Only an instance initialized with
  `drop_vended_secrets=True` drops them, and the routed client is what sets it. A plain
  `DuckDbClient` reads exactly as before: no extra cursor, no `duckdb_secrets()` scan, no lock.
  `run_command` is not a read path and is left alone. Pinned here by
  `test_an_analytics_read_keeps_no_vended_secret_either` in the battery, and by
  `test_an_analytics_read_drops_the_vended_secrets_too` and `test_a_plain_client_never_drops` in
  `test_duckdb_run_dynamic.py`. The expiry itself takes 15 minutes to show, so it is pinned in
  P2's `lake_slow` module.
- **Proposed row (RFC 0078):** `ASSUMED` — every read statement on a routed instance, dynamic
  or analytics, drops the vended secrets when it ends. This widens D-025's row, which stays as
  written.

## D-048 — A running statement's vended secret is invisible to another cursor; D-044's rule is withdrawn

- **Touches:** D-044 ("Dropping every `__internal_ic_` secret when one statement ends can drop
  the secret another statement was just vended") and its proposed row.
- **RFC said:** nothing. D-044 reasoned the race from the drop matching by prefix, and drops only
  when no dynamic statement is running.
- **Found:** a secret vended inside a statement is part of that statement's transaction. Until the
  statement ends, `duckdb_secrets()` on any other cursor does not list it, so a drop issued
  elsewhere cannot see it. Probed with a real `LoadTable` (another cursor counts no new
  `__internal_ic_` secret while the stream is open, and one after it is exhausted) and with a
  plain `BEGIN; CREATE TEMPORARY SECRET` (the drop leaves it, and it is there after `COMMIT`).
  Thirty-one dynamic statements dropping secrets while an analytics scan of 24 files ran left
  the scan intact. Two drops of the same secret from two connections do conflict: the second
  raises `TransactionException: Catalog write-write conflict`.
- **Because:** DuckDB's secret catalog is transactional, like the rest of its catalog.
- **Class:** `discovery`. It corrects D-044's premise, which was not probed.
- **Consequence:** the race D-044 guards against cannot happen. Its rule has a cost D-047
  exposes. Under sustained concurrent load the instance is never idle, so committed secrets
  pile up, and once the oldest expires the next statement on that table fails as in D-047. The
  counter is gone. Each read drops the committed vended secrets when it ends, and a per-instance
  lock serializes the drops, since two would conflict.

  The design now rests on two engine assumptions, and each has a tripwire.
  - A statement's vended secret stays uncommitted until the statement ends. The drop's
    docstring states it. P0's `test_a_running_statements_secret_is_invisible_to_another_cursor`
    fails first on an engine that lists a running statement's secret to other cursors.
  - Two drops of one secret cannot both succeed. This is why the lock exists. The `lock_removed`
    leg of `test_concurrent_drops_conflict_unless_serialized` fails first on an engine where
    they can, and the lock would then be unnecessary rather than wrong.

  Four more tests pin the rest:
  - `test_a_scan_keeps_reading_while_another_statements_drop_runs`, in the P0 module. A paused
    scan of an 8-file table keeps reading after the drop has taken another statement's
    leftover, and its own secret appears once it ends.
  - `test_duckdb_hides_a_secret_created_under_begin_until_commit`, the same visibility rule on
    a plain transaction.
  - `test_a_committed_leftover_is_dropped_while_another_statement_runs`. The drop does not wait
    for idle. Its running statement reads no table, so the scan test above is what shows a
    reader is not disturbed.
  - `test_concurrent_drops_conflict_unless_serialized`. Two reads drop the same leftover, forced
    to interleave by a barrier. With the lock, one waits out the barrier's timeout alone and the
    other finds nothing left to drop. Without it, one drop fails. That is its sabotage leg.
- **Proposed row (RFC 0078):** `ASSUMED` — the drop runs after every read statement, serialized
  per instance. This withdraws D-044's row, which stays as written.

## D-049 — A failed vended-secret drop retires the instance and never masks the read

- **Touches:** D-047 and D-048 (the drop after every read), §2.4 (lifecycle and eviction), and
  §4.5 (taxonomy).
- **RFC said:** nothing. The drop is not in the RFC. D-025 proposed it, and D-047 and D-048 put
  it on every read without saying what a failure does.
- **Found:** a review of D-047's fix found the drop in the read's `finally`. A drop that raised
  replaced the read's outcome. A failed read surfaced as the drop's error, and a good read
  lost its rows. Either way the leftover stayed, and under D-047 it fails every later read of
  its table once it expires.
- **Because:** the drop was written as cleanup, but its failure leaves state behind that breaks
  the instance later.
- **Class:** `spec-gap`.
- **Consequence:** a failed drop never raises over the read. The read's rows or its error come
  back, the failure is logged at warning, and the client is retired. A read that failed retires
  the client as well, because the leftover stays either way.

  A retired client refuses, with `duckdb_instance_retired` (infrastructure), every statement
  submitted after the retire, including one that was waiting for an admission slot: the check
  runs again once the slot is held, and the slot goes back. A statement already running
  finishes. The health check reports the refusal.

  `RoutedDuckDbClient.client_scope` evicts a retired instance at two points, each time only
  while the pool still holds that instance, so a scope that held it late spares its healthy
  successor.
  - When the scope that saw the retire ends.
  - When a scope starts. A timed-out read leaves its scope while its worker still runs (D-042),
    and the worker's failed drop can retire the instance after that scope has gone. The next
    scope for the tenant evicts it and builds a fresh one before yielding, so `health()` too
    rebuilds and then probes.

  Until that next call, or an LRU eviction, a retired instance lingers in the pool. It costs
  memory and nothing else. A retire that lands between the entry check and a statement is
  refused by that statement's own check, and evicted when the scope ends. Pinned by
  `test_a_failed_drop_after_a_good_read_returns_the_rows_and_retires_the_client`,
  `test_a_failed_drop_after_a_failed_read_raises_the_reads_error`,
  `test_a_statement_waiting_for_a_slot_is_refused_once_the_client_retires`,
  `test_a_retired_instance_is_evicted_and_its_successor_spared`, and
  `test_a_timed_out_read_still_drops` in the unit suite. The battery adds
  `test_a_failed_drop_retires_the_instance_and_the_next_call_rebuilds`, a real `DuckDbClient`
  under the routed client. With D-042, the battery's
  `test_a_late_worker_retire_is_evicted_by_the_next_call` pins the entry check. That test
  travels in D-042's commit, because only D-042 lets a worker outlive its scope. Each test was
  checked against its fix removed.
- **Proposed row (RFC 0078):** `ASSUMED` — a failed drop is logged, never raised over the read,
  and retires the instance, which the routed client evicts and rebuilds.

## Review findings — 2026-10-27

PR #685, after it was published. Five findings from CodeRabbit and CodeAnt, all fixed, plus
the Codecov patch check. None changes a proposed row. R-5 amends what D-034's consequence says
about quoting, and that entry stays as written.

| # | Severity | Finding | Status |
|---|---|---|---|
| R-1 | Medium | `provenance` is a `Literal`, which attrs does not enforce, and the module refused only the exact `"untrusted"`. A misspelt tier wired as trusted (CodeRabbit, CodeAnt) | Fixed — the config refuses a value outside the closed set (`duckdb_dynamic_read_provenance_invalid`), and the module admits only the exact `"trusted"` |
| R-2 | Medium | A caller cancelled mid-statement, by a disconnect or an outer `asyncio.timeout`, did not interrupt the statement or retrieve its late result. The worker ran past `statement_timeout` on its thread and a process-wide admission slot (CodeRabbit). The released `DuckDbClient` had the same gap, without the slot | Fixed — a cancelled caller takes D-042's path: flag, cancel, interrupt until the worker returns, retrieve its result. The cancellation is re-raised unchanged, and the slot still goes back from the worker |
| R-3 | Medium | `duckdb_session_setup_failed` carried the engine's text and chained its error. Setup writes the client secret into `CREATE SECRET`, and a DuckDB parser error quotes a window of the statement, cut at either end. The secret could reach the details and the server-error log, whole or in part (CodeRabbit) | Fixed — the text loses DuckDB's quote of the statement and both spellings of the secret, and the error is not chained |
| R-4 | Low | A retired client stayed retired through `close()` and `initialize()`, and refused every statement (CodeAnt). `initialize` reopens a closed client, though the routed client never does | Fixed — `initialize` clears the flag when it opens a connection. `close` has drained the old connection's workers by then |
| R-5 | Medium | `run_dynamic` split `use` on every dot, so `namespace="gold.sub"` issued `USE "lake"."gold"."sub"`, a parser error (CodeAnt) | Fixed — the catalog ends at the first dot and the rest is one schema. On the stack, DuckDB lists the nested Iceberg namespace `gold.sub` as one schema of that name. `USE "lake"."gold.sub"` resolves a bare table name; a two-part `sub.deep` does not |
| R-6 | — | Patch coverage: 14 lines and 2 branches of `routed_client.py`, 7 lines and 2 branches of `client.py`, with the unit and integration legs combined (Codecov) | Unit tests over fakes now cover them, except one branch: a submit that fails with no admission semaphore, which needs the executor shut down under a call |

Each fix was checked against its own removal. R-5 has a battery test as well,
`test_a_nested_namespace_is_one_schema_to_use`, which brings the battery to 76 tests.

---

# Unit 7 · RFC 0078 P2 — tightening

Branch `feat/rfc-0078-p2-tightening`, after P1 (#685).
RFC 0078 §8 P2 names three things. Same engine as Units 5 and 6 (`duckdb==1.5.6`, iceberg
`890b78a9c`), same stack, which gains two knobs: the tenant principals' token lifespan and the
warehouses' `sts-token-validity-seconds`.

- **The allowlist profile.** Nothing to build. P1 adopted it (D-027, D-036): the routed client
  sets `allowed_directories` to the tenant's prefix and then `enable_external_access=false`,
  both before `CREATE SECRET`, and the attestation reads both back. Re-checked here, in place.
- **Battery 11b and 11c, scheduled.** Built, run for real, and scheduled (D-051, D-052). The
  first real run found a defect in P1's analytics path and a false premise in D-044. P1 was
  not yet published, so the fix and both entries went there: D-047 and D-048, at the end of
  Unit 6, with D-049 from a review of that fix. This unit starts at D-050.
- **The DuckDB 2.0 re-probe.** Run against `duckdb==2.0.0` without touching the lock or
  `pyproject.toml` (D-053 to D-060). 2.0 is not adopted. Adopting it is a separate change, and
  as things stand it cannot happen by a lock bump alone (D-054, D-055).

P3 (compiled read) stays out of scope: it waits on RFC 0038, which is parked.

**Working assumptions.** The author has not answered Units 5 and 6. Every `ASSUMED` row there is
taken as the design, as Unit 6 did, D-047 to D-049 included. D-028 stays `OPEN` and is worked
under option (a), and D-042's `OPEN` row is kept as it stands. D-054 is decided: the extra is
capped below 2, on a branch of its own that goes to `main` first.

**Drift count: 0.** Eleven entries, D-050 to D-060: nine `discovery`, two `spec-gap`. None
changes product code. Units 5 and 6 are not edited here.

**Where each item lives.**

- 11b and 11c:
  [`test_lake_credential_expiry.py`](../tests/integration/test_forze_duckdb/test_lake_credential_expiry.py),
  marked `lake_slow`. `just test` deselects it, `just lake-slow` runs it, and
  [`lake-expiry.yml`](../.github/workflows/lake-expiry.yml) runs that recipe daily at
  05:30 UTC. One stack, one scenario per item, each test asserting one outcome.
- D-047's regression on the real leg: the 11b test
  `test_routed_reads_after_expiry_load_afresh_on_the_same_instance`, and its mechanism in
  `test_a_kept_secret_outranks_the_fresh_one_after_expiry`.
- The 2.0 re-probe: one-off scripts and the existing suites run on an overlay environment
  (`uv run --with duckdb==2.0.0`), recorded here only. Nothing pins 2.0 behaviour, because the
  repository does not run 2.0.

**11b and 11c, measured.** One run on 1.5.6 for the record: 6 passed in 1018.7 s, about 17
minutes. The 11c scenario took 101.6 s, which includes the stack start and seeding the 24-file
table. The 11b scenario took 914.2 s, almost all of it the wait for the 900 s credential. Every
leg came out as pinned. Before the D-047 fix, the same scenario as a scratch probe had the
analytics read after expiry fail. On 2.0, through the shim, every leg comes out the same except
the kept-secret one, which cannot arise because nothing is kept (D-053).

**Confirmed, so no entry.**

- The store enforces the expiry of a vended credential. The credential vended at t0, used
  directly with boto3, reads at t0 and gets `400 InvalidRequest: check key failed` from RustFS
  after expiry. Without this control, every read after expiry would prove nothing.
- Lakekeeper asked the store for a fresh credential on each `LoadTable`. Two loads two seconds
  apart returned different access keys, each with its full 900 s, so no cache handed out an
  older one.
- With the routed client's drop, a read after expiry starts from a fresh `LoadTable` and
  succeeds on the same instance, for dynamic and analytics reads alike (11b).
- The catalog token refreshes without a rebuild (11c). With 1 s tokens and a 75 s wait, a token
  fetched at the start is refused (`401`), and the instance built at the start reads again.
- §3.2 and the RFC's docs line hold on 1.5.6: the engine does not re-vend mid-statement. A
  statement held open across expiry makes one more store request, gets HTTP 400, and fails. It
  sends no new `LoadTable` (D-051).

## D-050 — The shortest catalog-token life the chain enforces is about 61 s

- **Touches:** RFC 0078 §7 item 11c ("Catalog token expiry → auto-refresh") and §3.2's catalog
  token bullet.
- **RFC said:** nothing about how short a token can be made, or when it stops working.
- **Found:** Keycloak issues a 1 s access token when a client's `access.token.lifespan` is 1, and
  takes the value without complaint. Lakekeeper keeps accepting that token for 60 s past its
  `exp`. Probed at 5 s steps: `200` up to 59.9 s past `exp`, `401` at 64.9 s, logged as
  "Token rejected: token has expired".
- **Because:** Lakekeeper validates the token with a 60 s leeway, the default of common JWT
  libraries.
- **Class:** `discovery`.
- **Consequence:** 11c waits the lifespan plus 60 s plus a margin, 75 s in all, and checks that a
  token fetched at the start is refused before it reads again. A principal disabled at the IdP
  keeps catalog access for its token lifespan plus 60 s. Revoking its grant is what cuts it at
  the next statement, within the authorizer's cache TTL (D-032).
- **Proposed row (RFC 0078):** `ASSUMED` — the deployment contract (§3.1) states the 60 s leeway
  next to the token lifespan, and points at grant revocation for an immediate cut.

## D-051 — What battery 11b exercises once every read drops its secrets

- **Touches:** RFC 0078 §7 item 11b, §3.2's mid-statement bullet, decision 14, D-025 and D-047.
- **RFC said:** "A statement after expiry succeeds via a fresh `LoadTable`. A statement spanning
  expiry either succeeds or fails loud, and the result is pinned as documented behavior."
- **Found:** two things changed what each half can mean.
  - With the drop, a routed read never finds an old secret, so "after expiry succeeds" holds by
    construction. What the leg still proves is that the store enforces expiry, that the next
    `LoadTable` vends a working credential, and that the instance needs no rebuild. It also pins
    D-047's regression: the analytics read runs last at t0 and first after expiry.
  - No forze path can hold a statement across expiry. `run_dynamic` fetches its probe and closes
    the cursor, `run_query_streamed` materializes the result before it yields, and decision 14
    sizes the credential at ten times the longest timeout. So the spanning half runs on a plain
    session (§3.4 steps 1 to 4) with a streaming scan of a 24-file table, paused after one row.
    On 1.5.6 the next fetch makes one store request, gets HTTP 400, and fails with
    `InvalidInputException` naming the HTTP error. No `LoadTable` goes out. That is "fails loud".
  - A third leg, also on a plain session with the file cache off, keeps its first secret and
    reads after expiry. It fails with `HTTPException` 400: D-047's mechanism, pinned so the
    reason for the drop is visible.
- **Because:** D-025 and D-047 removed the case the RFC wrote the item for, and decision 14
  already forbids the statement the second half describes.
- **Class:** `spec-gap`.
- **Consequence:** the module asserts six outcomes: two for 11c and four for 11b. The spanning
  and kept-secret legs pin engine behaviour, so a bump that adds a mid-statement re-vend
  (duckdb-iceberg#1352) fails them first. 2.0 does not add one, on this stack (D-053). RustFS
  answers an expired key with `400 InvalidRequest: check key failed`. AWS answers with
  `400 ExpiredToken`, and whether the extension's re-vend keys on that code was not tested.
- **Proposed row (RFC 0078):** `ASSUMED` — §7 item 11b reads as built above. This overrides the
  item's wording, which stays as written.

## D-052 — 11b and 11c run in their own scheduled workflow, under a marker of their own

- **Touches:** RFC 0078 §7 item 11 ("(b) and (c) are slow and run nightly") and §8's P2 bullet
  ("Battery 11b/c in the nightly matrix").
- **RFC said:** in the nightly matrix.
- **Built:** a `lake_slow` marker, registered in `pyproject.toml` and excluded by `just test`
  next to `perf` and `fuzz`. A `just lake-slow` recipe runs it. A new
  [`lake-expiry.yml`](../.github/workflows/lake-expiry.yml), daily at 05:30 UTC and on
  `workflow_dispatch`, runs that recipe with a 40-minute limit and the pinned actions of
  `ci.yml`.
- **Because:** `nightly.yml` is the DST matrix. A red nightly means "the simulator found an
  interleaving", and D-006 already kept a different failure out of it for that reason. The CI
  shards run `just test`, so excluding the marker there keeps the shards' 30-minute budget.
- **Class:** `spec-gap`.
- **Consequence:** one more workflow file, and about 20 runner-minutes a day. A cold runner also
  pulls the stack's images, about 0.56 GB compressed (D-031). The module sets its own 30-minute
  test timeout over `pyproject.toml`'s 300 s.
- **Proposed row (RFC 0078):** `ASSUMED` — battery 11b and 11c run as `lake_slow` in
  `lake-expiry.yml`. This overrides §8's "in the nightly matrix", which stays as written.

## D-053 — The DuckDB 2.0.0 re-probe: method, builds, and the outcome per row

- **Touches:** RFC 0078's fact-tag note ("every probe re-runs on a bump"), §6's last non-goal,
  §8's P2 bullet, and every Unit 5 and 6 entry that names the engine.
- **RFC said:** re-probe on DuckDB 2.0.
- **Found:** `duckdb==2.0.0` (`v2.0.0`, `d54cbbe3df`) ran through an overlay environment,
  `uv run --with duckdb==2.0.0`, which shadows the locked 1.5.6 and leaves the lock alone. The
  core repository serves its extensions, and `INSTALL` then `LOAD` work with autoinstall off:
  iceberg `4c0c0874c4`, httpfs `77392a7207`, and avro `345c3f4e82`, which iceberg pulls in.
  The P0 module, the P1 battery and the duckdb unit suite ran unmodified first. They ran again
  with a throwaway shim that prototypes adoption (D-054, D-055), so that the battery could get
  past session setup.

  | Row | On 2.0 |
  |---|---|
  | D-025 vended secrets outlive their statement | **changed**: discarded when it ends (D-056) |
  | D-026 a missing namespace sticks | unchanged |
  | D-027 an unmatched `s3://` path goes unsigned to public AWS | unchanged. Without step 2 the ambient key still signs; DuckDB's HTTP log no longer shows it (D-060) |
  | D-027 the allowlist profile, §9 q1 | **changed**: the catalog's requests pass the external-access check (D-055) |
  | D-028 nothing bounds a hung request | **changed**: `http_timeout` bounds it. Interrupt still does not (D-057) |
  | D-029 catalog refusals as the bare `duckdb.Error` | partly changed: a `CREATE TABLE` 403 is now an `HTTPException` (D-060). `ATTACH` 404 and 401, describe-only and revocation are unchanged |
  | D-030 neither credential fix is in the build | **changed**: both are (D-059) |
  | D-033 a `SET` on a cursor stays on it | unchanged |
  | D-034 `USE lake` fails | unchanged. `USE lake.gold` works |
  | D-035 `disabled_filesystems` reads back empty, `memory_limit` reformatted | unchanged |
  | D-046 an interrupt before `execute` is dropped | unchanged |
  | §3.2 one `LoadTable` per statement | unchanged |
  | §4.2 classification | partly changed: `PRAGMA version` and `PIVOT` (D-060) |
  | §4.3 `fetchmany` streams | unchanged |
  | 11b and 11c | unchanged: routed reads after expiry succeed, and a statement held open across expiry still fails with HTTP 400 and no new `LoadTable` (D-051) |
  | D-047 a kept secret outranks a fresh one | not reachable: nothing is kept (D-056) |
  | D-048 a running statement's secret is invisible elsewhere | not reachable, for the same reason |
  | D-049 a failed drop retires the instance | not probed: on 2.0 the drop finds nothing, so it has little to fail on |

  Two things are new on 2.0 and match no row: the client fails every query (D-054), and a name
  with an unknown first part resolves inside the tenant's own warehouse (D-058). D-032
  (OpenFGA's cache) belongs to the catalog and was not re-run. The idle footprint (§9 q4) was
  not re-measured.
- **Because:** 2.0 is a major release, and the fact tags say every probe re-runs on a bump.
- **Class:** `discovery`.
- **Consequence:** 2.0 fixes three things the design works around (D-025, D-028, D-030) and
  breaks two it relies on (D-054, D-055). Adopting it would take one change carrying all of
  these: the client fix (D-054); the allowlist naming the catalog and the IdP, with
  `HTTPFileSystem` left on (D-055); the attestation reading the `s3_*` options and
  `extension_directory` with `current_setting()` (D-060); the taxonomy matching a 403 inside an
  `HTTPException` (D-060); re-pinning the P0 module, whose version pin fails on the bump as
  designed; and a decision on nested namespaces (D-058). With the shim, fifteen tests of the
  battery and the unit suite still fail. Each traces to an entry here or to a shortcut of the
  shim itself.
- **Proposed row (RFC 0078):** `ASSUMED` — P2 does not adopt 2.0. The lock stays at 1.5.6, and
  adoption is its own change, carrying the list above.

## D-054 — On 2.0 `DuckDbClient` fails every query, and the dependency floor admitted 2.0

- **Touches:** `DuckDbClient.run_query`, every analytics adapter on top of it, and
  `pyproject.toml`'s `duckdb>=1.1.0`. RFC 0078 treats 2.0 as a bump forze chooses.
- **RFC said:** "DuckDB 2.0.0 shipped on 2026-10-21 and is **not** the pinned engine."
- **Found:** 2.0's Python API has no `fetch_arrow_table` on a connection or a cursor. The error
  suggests `to_arrow_table`, which 1.5.6 also has. `DuckDbClient.run_query` calls
  `fetch_arrow_table`, so every query raises `AttributeError` on 2.0. This is not about the
  lake: 39 tests fail for it in the unit suite alone, across the client, the analytics adapter
  and the sources. The floor has no upper bound. A fresh `pip install 'forze[duckdb]'` without this
  repository's lock resolves 2.0 today, and gets a client that fails every query.
- **Because:** 2.0 removed the method, and forze's floor was written before 2.0 existed.
- **Class:** `discovery`.
- **Consequence:** users meet this now, not at adoption. The author chose the cap: branch
  `fix/duckdb-below-2` sets the extra to `duckdb>=1.1.0,<2` with a docs note, and goes to `main`
  ahead of this branch. P2 changes neither the client nor the extra. Its docs page carries the
  same note, word for word. Switching to `to_arrow_table` belongs to the adoption change.
  Whether `to_arrow_table` exists at the 1.1.0 floor was not checked.
- **Proposed row (RFC 0078):** `ASSUMED` — capped below 2 until the adoption change (D-053).

## D-055 — On 2.0 the catalog's own requests pass the external-access check, so the P1 profile never builds

- **Touches:** D-027's proposed row (the allowlist profile, adopted in P1), Unit 5's confirmation
  of §9 q1 ("the REST catalog's traffic does not go through the filesystem layer"), §3.4 steps
  5 and 8, and battery 8.
- **RFC said:** §9 q1 asked whether catalog traffic survives the hardening. On 1.5.6 it does,
  with neither the catalog nor the IdP allow-listed.
- **Found:** on 2.0 the iceberg extension's OAuth2 token request and its REST requests go through
  the same access check as a file read. Probed on a plain session, one profile at a time:

  | Profile | On 2.0 |
  |---|---|
  | `disabled_filesystems='LocalFileSystem,HTTPFileSystem'`, external access on, before or after `ATTACH` | reads |
  | allowlist of the prefix only, external access off, before `CREATE SECRET` (P1's profile) | `CREATE SECRET` fails: "Could not get token … file system operations are disabled by configuration" |
  | the same, set after `ATTACH` | the next `LoadTable` fails the same way |
  | allowlist of the prefix, the catalog origin and the IdP origin | reads |
  | that, plus `HTTPFileSystem` disabled | "File system HTTPFileSystem has been disabled" |
  | `allowed_paths` naming the token endpoint only | the token passes; the catalog's `/v1/config` is refused |

  So `RoutedDuckDbClient` cannot build a session on 2.0. Every tenant fails with
  `duckdb_session_setup_failed`.
- **Because:** on 2.0 the extension's HTTP requests pass the filesystem layer's access check. On
  1.5.6 they did not.
- **Class:** `discovery`.
- **Consequence:** on 2.0 the session must give up one layer. Either the allowlist names the
  catalog and IdP origins and `HTTPFileSystem` stays enabled, or external access stays on and
  the allowlist goes. The first keeps more. A statement can then open `http://` URLs on those two
  origins and nothing else: an `https://example.com` read is still refused, by the allowlist
  rather than by the disabled filesystem. The second loses D-027's in-engine refusal. The shim
  took the first. The battery's HTTP-egress test then fails only on the wording of the refusal.
- **Proposed row (RFC 0078):** `OPEN` — for 2.0, choose between an allowlist that names the
  catalog and IdP origins with `HTTPFileSystem` enabled, and external access on with no
  allowlist. Either way, step 8 attests the HTTP refusal by effect.

## D-056 — On 2.0 a vended secret ends with its statement

- **Touches:** D-025 and its proposed row, D-044, D-047 and D-048.
- **RFC said:** §3.2 relayed the maintainer: vended secrets are "scoped to the transaction and
  discarded after it". D-025 found that false on 1.5.6.
- **Found:** on 2.0 it is true. After three autocommit statements, a session lists no
  `__internal_ic_` secret, and none is visible while a statement runs. A by-path read inside the
  table after the statement gets HTTP 403, "No credentials are provided". P0's three pins of the
  1.5.6 behaviour fail.
- **Because:** the 2.0 iceberg build discards the secret when the transaction ends.
- **Class:** `discovery`.
- **Consequence:** on 2.0 the routed client's drop finds nothing, and the engine closes D-025's
  by-path window itself. The drop still costs one query on `duckdb_secrets()` per statement.
- **Proposed row (RFC 0078):** `ASSUMED` — the drop stays on 2.0 as a belt. The adoption change
  re-pins P0's three tests to the 2.0 behaviour.

## D-057 — On 2.0 `http_timeout` bounds a hung catalog or store request

- **Touches:** D-028 and its `OPEN` row, D-042's `OPEN` row, the §4.3 timeout cell, and the docs
  page's "about 120 s".
- **RFC said:** a blocking HTTP read is bounded by `http_timeout`. D-028 found it is not, on
  1.5.6.
- **Found:** on 2.0 it is. The probe set `SET GLOBAL http_timeout=2` and `http_retries=0` after
  `ATTACH`, with the external file cache off. Pausing the catalog container made the next
  statement fail after 2.0 s, with `IOException: … Timeout was reached` on the `LoadTable`
  request. Pausing the store did the same on the manifest-list GET. An interrupt sent at 1 s
  still did not cut the request short: the statement ended at 2.0 s, by the timeout, not with
  `InterruptException`.
- **Because:** the 2.0 iceberg build takes the session's HTTP settings.
- **Class:** `discovery`.
- **Consequence:** on 2.0, option (b) of D-028 is delivered upstream. A hung request lasts
  `http_timeout × (1 + http_retries)`, not about 120 s, and the §4.3 cell becomes true as
  written. D-042's early return still matters, since interrupt still does not cut a request.
- **Proposed row (RFC 0078):** `ASSUMED` — on adoption, D-028 resolves to (b) for 2.0, and the
  docs restate the hung-request bound as `http_timeout × (1 + http_retries)`. Option (a) stays
  the answer for 1.5.

## D-058 — On 2.0 a name with an unknown first part resolves inside the tenant's own warehouse

- **Touches:** battery 4 ("tenant A names B's namespace, or `ATTACH`es B's warehouse → refusal,
  **never rows**"), D-041's adaptation of it, §5.1 and decision 12.
- **RFC said:** a name that does not resolve fails at the catalog.
- **Found:** on 1.5.6, `wh_tenant_b.gold.orders` fails at bind with `Catalog "wh_tenant_b" does
  not exist!`. On 2.0 an unknown first part is read as one level of a nested namespace. A plain
  DuckDB database then reports that schema `wh_tenant_b.gold` does not exist. The iceberg
  extension instead sends only the last level to the catalog. With `USE lake.gold`,
  `wh_tenant_b.gold.orders` and `zzz.gold.orders` both send `LoadTable` for
  `namespaces/gold/tables/orders`, and both return tenant A's own rows. Without `USE`,
  `lake.zzz.gold.orders` does the same.
- **Because:** 2.0 resolves a multi-part name as a nested namespace, and the 2.0 iceberg build
  drops all but the last level when it builds the request.
- **Class:** `discovery`.
- **Consequence:** confinement holds. The principal and the warehouse are the tenant's, so the
  rows are A's own, never B's. Battery 4's first leg would see rows where it expects a refusal.
  The real defect is inside one tenant. In a warehouse with nested namespaces, `a.gold.orders`
  and `b.gold.orders` would both read `gold.orders`, so a statement can read a namespace it did
  not name. This should be reported to duckdb-iceberg.
- **Proposed row (RFC 0078):** `ASSUMED` — on adoption, battery 4 asserts "never B's rows" for
  this leg instead of a refusal. The deployment contract forbids nested namespaces in a tenant
  warehouse until the extension resolves them in full.

## D-059 — On 2.0 both credential fixes are in, and battery 17 still cannot run against Lakekeeper

- **Touches:** D-030 and its proposed row, and battery 17.
- **RFC said:** whether the pinned build has #1378's fix and #1536 is 🔎, and "Battery item 17
  pins it either way". D-030 deferred item 17 to the 2.0 re-probe.
- **Found:** the 2.0 iceberg build, `4c0c0874c4` (2026-10-19), has both. GitHub's compare puts
  it 688 commits ahead of #1379's merge (`28e62cb`, the fix for #1378) and 171 ahead of #1536's
  (`6570418`), and behind neither. duckdb-iceberg#1390 is closed. Neither fix was exercised
  live. The empty-`CLIENT_ID` case needs an IdP that issues a token without a client id, and
  Keycloak does not.
- **Because:** both fixes landed on `main` before the 2.0 line was cut.
- **Class:** `discovery`.
- **Consequence:** on 2.0 the build no longer needs a non-empty `client_id`, and refusing an
  empty one stays harmless. Battery 17 still needs a catalog that vends two or more credentials
  with nested prefixes for one table. Lakekeeper vends exactly one, on 2.0 as on 1.5.6. 2.0
  puts the fix in the build. It does not make the case reachable.
- **Proposed row (RFC 0078):** `ASSUMED` — battery 17 stays deferred until a catalog in the
  fixture vends nested-prefix credentials. The empty-`client_id` refusal stays.

## D-060 — Smaller 2.0 deltas the adoption change must carry

- **Touches:** §4.2 (classification), §4.5, D-029 and D-038, §3.4 step 8, batteries 5 and 9, and
  P0's battery 5 pin.
- **RFC said:** the 1.5.6 behaviour, as Units 5 and 6 pin it.
- **Found:**
  - A catalog 403 on `CREATE TABLE` arrives as an `HTTPException` carrying `Forbidden_403`, not
    as the bare `Error`. The adapter's HTTP pattern looks for `HTTP 403`, so this maps to
    `infrastructure`. A store 403 still reads "(HTTP 403 Forbidden)" and still maps to
    `dynamic_read_permission_denied`, because the adapter's pattern takes both its old wording
    ("HTTP code 403") and its new one. Only a statement past classification can reach the
    `CREATE TABLE` case.
  - `PRAGMA version` classifies as `PRAGMA`, not `SELECT`, so it is refused. `PIVOT` comes back
    as one statement of type `MULTI`, refused as `dynamic_read_write_refused` rather than as
    `dynamic_read_multi_statement`. Both are still refused, and the compiler emits neither.
  - `duckdb_settings()` no longer lists the `s3_*` options or `extension_directory`.
    `current_setting()` still reads them, so step 8 must read them that way, or it attests
    nothing for them.
  - `lock_configuration` now refuses `CALL enable_logging(…)`. Battery 5 turns logging on after
    the lock, so on 2.0 it must turn logging on first.
  - DuckDB's HTTP log no longer carries the SigV4 `Credential=` field, which P0's ambient-key pin
    reads. On 2.0 the read without step 2 still succeeds, and the store refuses unsigned reads,
    so the ambient key signed it. The pin just cannot see that.
  - The lock refusal quotes the option name twice (`""disabled_filesystems""`). The adapter
    matches on "the configuration has been locked", which still holds.
- **Because:** 2.0 changed each of these.
- **Class:** `discovery`.
- **Consequence:** none on 1.5.6.
- **Proposed row (RFC 0078):** `ASSUMED` — the adoption change carries each item. A 403 inside an
  `HTTPException` maps to `dynamic_read_permission_denied`. Step 8 reads the `s3_*` options and
  `extension_directory` with `current_setting()`. Battery 5 turns logging on before the lock.
  P0's ambient-key pin reads the store's request log. The classification tests follow the new
  types.

## Review findings — 2026-10-28

PR #690, after it was published. Two findings from CodeRabbit and CodeAnt, both fixed. Neither
changes a proposed row.

| # | Severity | Finding | Status |
|---|---|---|---|
| R-1 | Low | D-054 describes the dependency as it stood when written: no upper bound, and the cap on its own branch. #679 has since merged, so `main` caps the extra at `duckdb>=1.1.0,<2` and the lock records 1.5.6; D-054 stays as written (CodeRabbit). | Recorded here |
| R-2 | Medium | `just test -m integration` replaced the recipe's `not lake_slow`, since pytest keeps the last `-m`, so the expiry battery ran (CodeAnt). | Fixed: the duckdb integration conftest skips a `lake_slow` test unless the marker expression names it |

---

# Unit 8 · RFC 0078 — DuckDB 2.0 adoption

Branch `feat/duckdb-2`, on `main` after P1 (#685) and P2 (#690). Scope: make `duckdb==2.0.0` (released 2026-10-21) the locked engine, carry
D-053's list, and keep DuckDB 1.5 supported. Same stack as Units 5 to 7. Two builds:
`duckdb==2.0.0` with iceberg `4c0c0874c4`, the lock's, and `duckdb==1.5.6` with iceberg
`890b78a9c`, run as an overlay (`uv run --with duckdb==1.5.6`).

**Working assumptions.** The author has not answered Units 5 to 7. Every `ASSUMED` row there is
taken as the design. D-055 was `OPEN`; this unit answers it under the maintainer's standing
instruction, "the most reasonable choice for a production framework" (D-062, D-063). D-054's cap
(`<2`) went to `main` as #679. This unit sets that `pyproject.toml` line to `>=1.5.6,<3`, and
rewords #679's changelog entry, which no release has shipped, to the fix as it now stands. D-042's early
return stays, and D-028 stays `OPEN` for 1.5 (D-068).

**Drift count: 0.** Sixteen entries, D-061 to D-076: ten `discovery`, six `spec-gap`. Product
code changes in four places: the plain client's result fetch (D-061), the routed session
profile and its attestation (D-062, D-063, D-065, D-075), the dynamic-read classification
(D-066, D-072, D-076), and the taxonomy (D-067). D-072 to D-076 came out of a review of the
branch before it was published, each probed on both builds against the stack. D-072 was a
defect: D-066's check walked table references only, and a table function went round it. Units
5 to 7 are not edited here. D-054's cap is superseded by D-061.

**Where each item lives.**

- The plain client: `DuckDbClient.run_query` and `_ignore_arrow_copy_warning`; pinned by
  `test_run_query_does_not_warn_about_the_arrow_copy`.
- The session profile: `_allowlist`, `_session_statements`, `_expected_settings`, `_setting`
  and `_attest` in `routed_client.py`, and the new `RoutedDuckDbClient.ca_cert_file`. Battery 8
  (`TestHttpEgress`) and 14 (`TestAttestation`) pin it on the stack. The unit suite pins the
  statements (`test_the_session_allow_lists_the_prefix_the_catalog_the_idp_and_the_ca_bundle`).
- HTTPS, which the stack does not serve: the P0 module's
  `test_on_2_https_needs_the_ca_bundle_on_the_allowlist`, against a local TLS server with a
  throwaway CA.
- The classification: `_refuse_indirect_reads` in `client.py`, which refuses unattached
  catalogs (D-066), table functions and paths (D-072) and `PRAGMA` (D-076). The unit suite,
  batteries 4, 5 and 8, and the P0 pin `test_an_unknown_first_part_is_a_nested_namespace_on_2`.
- What the engine's allowlist does not do: the P0 pins `test_the_allowlist_resolves_no_dot_segments`
  and `test_a_redirect_is_followed_past_the_allowlist` (D-073, D-074).
- Version-specific facts: the P0 module and the battery branch on the major. The P0 version
  pin admits exactly the two probed builds (`_PROBED`).
- 1.5 in CI: `just test-duckdb-1x`, run by `ci.yml`'s duckdb shard after `just test` (D-070).

**The battery on the adopted profile.** Every item, run against the stack on both builds.

| Item | 2.0.0 | 1.5.6 |
|---|---|---|
| 1 fixture self-test | pass | pass |
| 3 disjoint tenants | pass | pass |
| 4 cross-tenant by name | refused, including `zzz.gold.orders`, `lake.zzz.gold.orders` (D-066), `query(…)` and `query_table(…)` (D-072). Stubbed: A's own rows (D-058, D-072) | refused. Stubbed: `BinderException` |
| 5 cross-tenant by path | refused by classification (D-072). Stubbed: refused by the allowlist, no request logged | the same |
| 6 classification | pass | pass |
| 7 local filesystem | refused by the allowlist ("file system operations are disabled by configuration"); the process control refuses with the session's layer gone | the same |
| 8 HTTP egress | every URL refused by classification (D-072). Stubbed: `https://example.com` and the catalog's and IdP's siblings refused; the catalog tree answers 401 (D-064) | the same |
| 9 lock | pass, with the doubled quotes of D-060 | pass |
| 10 read-only | pass. Without `READ_ONLY`, a CTAS is refused by the catalog (403) before it stages (D-067) | pass. A CTAS is refused by the allowlist where it stages |
| 12 shell | pass | pass |
| 13 pool | pass | pass |
| 14 attestation | every step removed once is refused; an allowlist entry removed fails setup (the catalog or IdP is refused); the catalog's origin allow-listed fails by effect (D-075) | the same, except an allowlist entry removed builds and fails attestation |
| 16 taxonomy | pass | pass |
| 11b, 11c | 6 passed in 1014.8 s (`just lake-slow`), and in 1020.4 s after the review's changes. The kept-secret leg reads (D-056), and the held-open leg logs no status (D-067) | 6 passed in 1019.1 s through the overlay, after the review's changes (D-070) |
| 17 | deferred (D-059) | deferred |

**Counts.** The DuckDB unit and integration suites, `lake_slow` excluded: 389 passed on 2.0.0
(`just test`) and 389 on 1.5.6 (`just test-duckdb-1x`), in about 80 s each with the stacks; 270
of them are the unit suite. Before the review's changes it was 361 on each. On a 1.5.0 overlay the routed battery passed 75 of 79
(D-061).

**Confirmed, so no entry.**

- The vended-secret drop runs on 2.0 and finds nothing, under `lock_configuration` too (D-056).
  P0's three D-025 pins now pin each build.
- `http_timeout` reads back in whole seconds, and `lock_configuration` refuses every `SET` of
  the profile on the parent connection and on cursors, on both builds.
- `ca_cert_file` set to a CA a client trusts works on both builds; 1.5.6 reads it outside
  DuckDB's filesystem, so neither the allowlist nor `LocalFileSystem` matters there.
- A path entry matches exactly, on both builds: the token endpoint with `/x`, `?q` or `#f`
  added is refused, and so is a file beside the CA bundle or the bundle's path with `x` added.
  A directory entry is a directory: `tenant-ab` and `catalogx` are refused, and an entry
  written without its slash reads back with one, so its siblings are refused too.
- `READ_ONLY` refuses `CREATE SCHEMA lake.…` on both builds before any request. `CREATE TABLE`
  looks the table up in the catalog first.

## D-061 — The plain client fetches with `to_arrow_table`, which exists from 1.5.0 and is all 2.0 keeps

- **Touches:** D-054 and its row, which this entry supersedes ("Switching to `to_arrow_table`
  belongs to the adoption change"; "Whether `to_arrow_table` exists at the 1.1.0 floor was not
  checked"), `DuckDbClient.run_query`, and the extra's range.
- **RFC said:** nothing. D-054 capped the extra below 2, until the adoption change.
- **Found:**
  - A cursor's `to_arrow_table` is absent on 1.2.0, 1.3.0, 1.4.0 and 1.4.4, and present from
    1.5.0. On 1.5.6, `fetch_arrow_table` raises a `DeprecationWarning` naming it. On 2.0.0 it is
    the only Arrow fetch left on a cursor. Rows and types match on both builds (integer,
    string, decimal, `NULL`, an empty result).
  - On 2.0.0 every Arrow fetch from an executed cursor warns: "Arrow output on a DB-API result
    makes an extra copy of the rows, use con.sql(query).to_arrow_table() instead". The
    relation path it names exists from 1.2.0 and does not warn, but binds a `SELECT` twice.
    Against a local HTTP server, `sql(q).to_arrow_table()` made three requests where
    `execute(q)` made two, on both builds. On a lake that is a second `LoadTable` per statement.
  - 1.1.0 has no CPython 3.13 wheel, and its sdist fails to build. The floor never installed on
    this project's Python.
  - The routed battery on 1.5.0 (extensions installed by hand, D-071) passes 75 of 79. All
    confinement items pass. Four outcomes differ from 1.5.6: a catalog 401 maps to
    `infrastructure`, a describe-only read times out instead of being refused, a CTAS reaches
    the catalog first, and a persistent-secrets fault fails attestation instead of setup.
- **Because:** 1.5 added `to_arrow_table` to the cursor, and 2.0 removed the rest.
- **Class:** `discovery`.
- **Consequence:** one call on both majors. The 2.0 warning is filtered for the client module
  only, by `initialize`. A filter set at import does not survive pytest, which restores the
  filters after collection, and an application suite run with `filterwarnings = error` would
  then fail every query on 2.0. The extra becomes `duckdb>=1.5.6,<3`: the plain client needs
  1.5.0, and 1.5.6 is the one 1.x build the routed client is verified on, so every admitted
  1.x build is a verified one. Users on 1.1 to 1.5.5 must upgrade, which the changelog marks.
  D-054 is superseded: its cap below 2 was the stopgap until this change.
- **Proposed row (RFC 0078):** `ASSUMED` — the extra is `duckdb>=1.5.6,<3`, and both clients run
  on both majors with one code path. This supersedes D-054's row.

## D-062 — D-055 answered: one allowlist of the prefix, the catalog tree and the token endpoint, and no filesystem disabled

- **Touches:** D-055 (`OPEN`), D-027's proposed row, §3.4 steps 5 and 8, §3.5's rows "No local-disk
  read/write" and "No arbitrary HTTP egress", and batteries 7, 8 and 14.
- **RFC said:** §3.4 step 5 sets `disabled_filesystems='LocalFileSystem,HTTPFileSystem'`. D-027
  adds an allowlist of the prefix with external access off. D-055 leaves two options open.
- **Found:** D-055's first option, narrowed. `allowed_directories` names the prefix and the
  catalog's base URI as a directory, `allowed_paths` names the token endpoint as one exact
  path, and external access goes off before `CREATE SECRET`. D-055 probed whole origins; this
  is the narrowest set that builds. It builds, attests and reads on both builds. Under it, on
  both builds, these are all `PermissionException` "Cannot access file … file system
  operations are disabled by configuration": local reads and writes (`/etc/passwd`,
  `/proc/self/environ`, `COPY TO`, a local `ATTACH`, a `glob`, `INSTALL`), any other URL, and
  B's prefix, before any request. With `HTTPFileSystem` also disabled, 2.0 refuses the catalog
  (D-055). With `LocalFileSystem` disabled, 2.0 cannot make an HTTPS request (D-063).
- **Because:** on 2.0 the allowlist is the one check that admits the extension's own requests
  and refuses a statement's. The disabled filesystems refuse both.
- **Class:** `discovery`.
- **Consequence:** one layer inside the engine, for local and HTTP alike, where 1.5 had two for
  local paths. The outer controls, the process filesystem and the egress policy, stay primary
  (§3.5). Battery 7's second leg still proves the process control. 1.5.6 runs the same profile,
  so the battery tests the production profile on both builds. Step 8 attests the refusals by
  effect, a local path and an unlisted URL, as D-055's row asked.
- **Proposed row (RFC 0078):** `ASSUMED` — §3.4 step 5 is the allowlist above, set before
  `CREATE SECRET`, and `disabled_filesystems` is not set. §3.5's two "promise" rows name the
  allowlist. This overrides §3.4 step 5 and D-027's row, which stay as written.

## D-063 — On 2.0 every HTTPS request reads the CA bundle through the allowlist, so `LocalFileSystem` stays on and the bundle is configured

- **Touches:** D-062, §3.4's connect options and step 5, §3.1 (the deployment contract), and the
  stack, which serves plain HTTP only.
- **RFC said:** nothing about TLS.
- **Found:**
  - With external access off and `https://example.com/` allow-listed, 2.0.0 refuses the read:
    "Cannot read a CA certificate bundle: file system access is restricted by configuration.
    Add one of /etc/ssl/certs/ca-certificates.crt, … to allowed_paths, point ca_cert_file at an
    allowed file, or disable server certificate verification". With the bundle in
    `allowed_paths` it reads. With `LocalFileSystem` disabled as well, it is refused again. 1.5.6
    reads in all four cases.
  - Once `ca_cert_file` is set, 2.0 hands the file to curl for every request, plain HTTP too.
    An empty file fails the token request: "Failed to set curl option 40309".
  - A by-path read inside the prefix with no vended secret behind it heads for the public AWS
    endpoint (D-040). On 2.0 under the allowlist it now stops at the bundle, before any request.
  - DuckDB reports a symlink in `allowed_paths` as its target.
- **Because:** 2.0's `httpfs` reads the bundle through DuckDB's filesystem, which honours
  `enable_external_access` and the disabled filesystems.
- **Class:** `discovery`.
- **Consequence:** `RoutedDuckDbClient` gains `ca_cert_file`, resolved to its real path at
  construction. When it is set, the session sets `ca_cert_file` and allow-lists the path, and
  step 8 reads it back. Without it, a 2.0 session with an HTTPS endpoint fails setup with
  DuckDB's own message, so this fails closed. A statement can read the bundle, which holds
  public certificates only. `allowed_paths` also admits a write to it: classification refuses
  `COPY`, and the deployment's read-only filesystem is the outer control.
- **Proposed row (RFC 0078):** `ASSUMED` — the deployment contract (§3.1) names the CA bundle as
  the routed client's `ca_cert_file` whenever the catalog, the IdP or the store is HTTPS.

## D-064 — What the allowlist opens over HTTP: the catalog's tree and the token endpoint, with no token

- **Touches:** §3.5's "No arbitrary HTTP egress" row, battery 8, and D-055's consequence ("A
  statement can then open `http://` URLs on those two origins").
- **RFC said:** `HTTPFileSystem` disabled refuses every `http(s)://` read.
- **Found:** under the profile, on both builds, `read_text('<catalog uri>/v1/config')` goes out
  and Lakekeeper answers 401. A GET on the token endpoint gets 405. The catalog origin's
  `/health` and the IdP's `/certs` are refused by the allowlist. The requests carry no bearer
  token: the catalog secret is an `iceberg` secret, not an HTTP one.
- **Because:** a directory entry matches by prefix, a path entry exactly.
- **Class:** `discovery`.
- **Consequence:** a statement can send unauthenticated GETs to two endpoints the deployment
  already trusts, which is less than D-055 expected. The catalog's tree is shared by every
  tenant. Since D-072 a dynamic read cannot name a URL at all, so only analytics SQL, which is
  code, can do this. Sending data out by URL needs control of the catalog or the IdP. Battery 8
  pins both halves, with classification stubbed. `LakeTenantCatalog` now refuses a `uri`
  or `oauth2_server_uri` that is not an http(s) URL, since each widens the allowlist.
- **Proposed row (RFC 0078):** `ASSUMED` — §3.5's HTTP row reads "egress policy; inside the
  engine, the allowlist bounds HTTP to the catalog's tree and the token endpoint".

## D-065 — Step 8 reads each setting with `current_setting()`, one query each

- **Touches:** §3.4 step 8, D-035, and D-060's attestation item.
- **RFC said:** step 8 reads `duckdb_settings()`.
- **Found:** 2.0's `duckdb_settings()` leaves out the `s3_*` options and `extension_directory`
  (D-060). `current_setting()` reads them on both builds, as typed values. But on a fresh
  cursor, `current_setting()` of an extension option the session never set raises: "Setting
  with name "s3_access_key_id" is not in the catalog, but it exists in the httpfs extension".
  On the parent connection it returns `NULL`. Battery 14's fault that skips the `s3_*` clear
  showed it: the error escaped step 8 and reached the caller as the statement's
  `dynamic_read_statement_invalid`. Lists read back sorted.
- **Because:** an extension option is not in a new connection's catalog until it is set.
- **Class:** `discovery`.
- **Consequence:** step 8 reads one setting per query, and one it cannot read counts as a
  problem. It now runs inside the setup guard, so any other error there is
  `duckdb_session_setup_failed`, never a statement's code. That adds about twenty queries per
  instance build. Battery 14 pins every step's removal on both builds.
- **Proposed row (RFC 0078):** `ASSUMED` — step 8 reads each setting with `current_setting()` on a
  fresh cursor, and treats one it cannot read as unattested.

## D-066 — Classification refuses a table named through a catalog that is not attached, or nested past three parts

- **Touches:** D-058 and its row, §4.2, battery 4, and decision 12.
- **RFC said:** a name that does not resolve fails at the catalog. D-058 proposed asserting
  "never B's rows" and forbidding nested namespaces in the deployment contract.
- **Found:** D-058 re-confirmed on 2.0.0. `zzz.gold.orders`, `wh_tenant_b.gold.orders` and
  `lake.zzz.gold.orders` all return tenant A's rows. `json_serialize_sql` parses without
  binding and gives each table reference's catalog, schema and table on both builds. On 2.0 it
  also gives the full dotted path (`qualified_name.path`), the levels the extension drops. 1.5.6
  cannot parse a four-part name ("NameListToString NOT IMPLEMENTED"). `get_table_names` is no
  use: it binds table functions, and an `iceberg_scan` in it raised the allowlist's refusal, so
  it does I/O.
- **Because:** D-058 left the safer option open, and refusing is it.
- **Class:** `spec-gap`.
- **Consequence:** after the `SELECT` check, the client serializes the classified statement. It
  refuses any table whose catalog is not attached (compared case-insensitively) or whose path
  has more than three parts, with `dynamic_read_statement_invalid`. That is one parse-only
  query per dynamic read, with no I/O. Both builds give the same answer, so battery 4 keeps
  asserting a refusal. D-058's "never B's rows" becomes the stubbed leg's assertion on 2.0.
  Analytics reads are not checked, since their SQL is code. A view's body is resolved by the
  engine, not by this check. As built here the check walked table references only, and a table
  function taking a name went round it: D-072 closes that.
- **Proposed row (RFC 0078):** `ASSUMED` — this overrides D-058's row: classification refuses such
  names. The deployment rule against nested namespaces stays, as a second line.

## D-067 — D-060's deltas, carried; on 2.0 a CTAS reaches the catalog first, and a failed request logs no status

- **Touches:** §4.5, D-029, D-038, §4.2, batteries 5, 9 and 10, and D-060's row.
- **RFC said:** the 1.5.6 behaviour, as D-060 lists it.
- **Found:**
  - With `READ_ONLY` taken away and classification stubbed, a CTAS on 2.0 is refused by the
    catalog (403, `NamespaceActionForbidden`) before it writes anything. On 1.5.6 it stages a
    local file first, and the allowlist refuses that.
  - DuckDB 2's HTTP log records a failed GET with `'response': NULL`, where 1.5.6 records its
    status. Battery 11b's held-open leg reads the store request's status from that log. On 2.0
    it reads empty, while the error still names HTTP 400.
- **Because:** 2.0's iceberg build creates the table in the catalog first, and 2.0's logger
  writes no response for a request that failed.
- **Class:** `discovery`.
- **Consequence:** the rest of D-060 is carried as proposed, with one change.
  - The taxonomy maps `Unauthorized_401` and `Forbidden_403` inside an `HTTPException` to
    `dynamic_read_permission_denied`. Both CTAS refusals map there.
  - On 2.0, `PRAGMA` is refused as `PRAGMA` and `PIVOT` as `MULTI`. The tests pin each build.
  - Battery 9 matches the lock refusal with either quoting, and tries
    `SET allowed_directories=['/']` instead of `SET disabled_filesystems=''`, which no longer
    guards anything. Battery 5 turns logging on before the lock, through the sequence seam.
  - The change: P0's ambient-key pin checks the key on 1.5 only. On 2.0 it rests on the read
    succeeding against a store that refuses unsigned reads (battery 1). Reading the store's
    request log, as D-060 proposed, was not built.
  - Battery 11b's held-open leg asserts one store request on both builds, with its status
    `BadRequest_400` on 1.5 and empty on 2.0.
- **Proposed row (RFC 0078):** `ASSUMED` — D-060's row stands, except that P0's ambient-key pin on
  2.0 infers the signature from the read rather than from the store's log.

## D-068 — On adoption: the drop stays and finds nothing, and a hung request lasts `http_timeout` × (1 + `http_retries`) on 2.0

- **Touches:** D-056, D-057, D-028 (`OPEN`), D-042 (`OPEN`), and the docs' "about 120 s".
- **RFC said:** a blocking HTTP read is bounded by `http_timeout`.
- **Found:** P0's D-025 pins, re-pinned per build. On 2.0 no `__internal_ic_` secret exists after
  a statement, while one runs, or after a rollback. The routed client's drop runs and finds
  nothing, under the lock too. D-057 was not re-measured: Unit 7's 2 s probe stands.
  `http_retries` defaults to 3 on both builds, and the routed client does not set it.
- **Because:** 2.0 ends the secret with its statement and honours `http_timeout`.
- **Class:** `spec-gap`.
- **Consequence:** the drop stays as a belt, at one `duckdb_secrets()` query per read. D-042's
  early return stays, since an interrupt still does not cut a request short. The docs and
  docstrings state the hung-request bound per build.
- **Proposed row (RFC 0078):** `ASSUMED` — D-028 resolves to option (b) on 2.0, with the bound
  `http_timeout` × (1 + `http_retries`). On 1.5 it stays `OPEN`, worked under option (a).

## D-069 — The lock moves to 2.0.0 with a newer uv, and one unrelated wheel drops with it

- **Touches:** `uv.lock`.
- **RFC said:** nothing.
- **Found:** the local uv 0.10.10 rewrites the lock as revision 3, and so does uv 0.11.6. uv
  0.13.6 keeps revision 5. `uv lock --upgrade-package duckdb` under 0.13.6 moves `duckdb` from
  1.5.6 to 2.0.0 (abi3 wheels) and updates its specifier. It also drops one wheel line,
  zensical 0.0.71's armv7l. 0.11.6 drops the same line, so it comes from the index, not the
  tool. PyPI confirms it: `https://pypi.org/pypi/zensical/0.0.71/json` lists nine files and no
  armv7l wheel (a first query timed out; the second answered). uv 0.10.10 then accepts the
  lock: `uv lock --check` passes and `uv sync` leaves it alone.
- **Because:** revision 5 postdates uv 0.11, and the index no longer lists that wheel.
- **Class:** `discovery`.
- **Consequence:** the lock's diff is `duckdb`, its specifier and that one wheel line. CI's
  `setup-uv` installs a current uv. A relock with a uv older than 0.12 would downgrade the
  format.
- **Proposed row (RFC 0078):** `ASSUMED` — the lock pins the newest admitted DuckDB, 2.0.0, and
  1.5.6 runs as an overlay (D-070).

## D-070 — 1.5 stays tested: the duckdb shard runs the DuckDB suites again on 1.5.6

- **Touches:** CI and D-061.
- **RFC said:** nothing. The fact tags say every probe re-runs on a bump.
- **Built:** `just test-duckdb-1x`, which runs the unit and integration DuckDB suites under
  `uv run --with duckdb==1.5.6` with `just test`'s markers. It first asserts the overlay really
  gives a 1.5 build, so a resolver change cannot run the suites on the lock's 2.0 unnoticed.
  `ci.yml`'s duckdb shard runs it after `just test`. `lake_slow` ran once on 1.5.6 through the
  overlay: 6 passed in 1019.1 s. The scheduled `lake-expiry` workflow covers the lock's 2.0 only.
- **Because:** the range admits 1.5.6, and the lock no longer exercises it.
- **Class:** `spec-gap`.
- **Consequence:** the duckdb shard runs about twice as long, with no coverage upload from the
  second run. A 1.5.x release after 1.5.6 is admitted but untested until the overlay pin and
  `_PROBED` move together.
- **Proposed row (RFC 0078):** `ASSUMED` — 1.5 support is CI-tested at 1.5.6 only.

## D-071 — The image needs `avro` too: `iceberg` loads it, and fails without it

- **Touches:** §3.4's connect options and step 1 ("pre-installed; INSTALL never runs at
  runtime"), the docs' `extension_directory` line, and the stack's extension install.
- **RFC said:** the image holds `httpfs` and `iceberg`.
- **Found:** from an extension directory holding only `httpfs` and `iceberg`, with autoinstall
  off, `LOAD iceberg` fails on both builds: "The iceberg extension requires the avro extension".
  On 1.5.0, `INSTALL iceberg` does not fetch `avro`, so the stack's session setup failed there.
  Battery 14's extension-directory test copies the whole installed directory, `avro` included,
  so it never saw this.
- **Because:** the iceberg build loads `avro` at its own initialization.
- **Class:** `spec-gap`.
- **Consequence:** the stack installs `avro` with the other two, and the docs and the
  `extension_directory` docstring name all three. An image built from the old docs fails setup
  on the first tenant (`duckdb_session_setup_failed`), so it fails closed.
- **Proposed row (RFC 0078):** `ASSUMED` — §3.4 step 1's pre-installed set is `httpfs`, `iceberg`
  and `avro`.

## D-072 — A table function or a path went round D-066's check; classification now allows three table functions and no path

- **Touches:** D-066, D-058, §4.2 ("Classification is a belt"), decision 9, and batteries 4, 5
  and 8.
- **RFC said:** §4.2 classifies by statement type, and notes that a `SELECT` can still reach a
  side-effecting table function. D-066 added a check over table references.
- **Found:** the check walked `BASE_TABLE` nodes only. On 2.0.0, through the shipped session,
  `SELECT … FROM query('FROM zzz.gold.orders')`, `query_table('zzz.gold.orders')` and
  `query_table('wh_tenant_b.gold.orders')` all return tenant A's rows. That is D-058 again,
  through a table function. 1.5.6 refuses them at bind. `json_serialize_sql` shows every table
  function as a `TABLE_FUNCTION` node with its name, on both builds. It shows a quoted path in
  `FROM` (`FROM 's3://…'`, which DuckDB reads as a file) as a `BASE_TABLE` with no catalog.
  `read_parquet`, `iceberg_scan`, `read_text`, `glob` and `duckdb_secrets()` passed the check
  too, leaving only the allowlist and classification by type in their way.
- **Because:** D-066 checked what a statement names as a table, not what else can open one.
- **Class:** `spec-gap`.
- **Consequence:** classification refuses, with `dynamic_read_statement_invalid`, any table
  function but `range`, `generate_series` and `unnest`, and any table name that looks like a
  path or a URL (it holds `/`, `:` or `.`). That covers nested positions too: subqueries, CTEs,
  joins and `LATERAL`. A dynamic read can then open nothing but tables of an attached catalog,
  by name. Batteries 5 and 8 assert the refusal, then stub classification to keep proving the
  allowlist underneath. Widening the list is a code change, and a reviewed one.
- **Proposed row (RFC 0078):** `ASSUMED` — §4.2's classification also refuses every table
  function outside `{range, generate_series, unnest}` and every path-like table name. This
  extends D-066's row.

## D-073 — The engine's allowlist resolves no dot-segments

- **Touches:** D-062, §3.5's path and HTTP rows, battery 5, and the attestation (D-075).
- **RFC said:** nothing about path normalization.
- **Found:** probed on both builds through the shipped session, with logging on:
  - `<catalog>/../management/v1/info`, `%2e%2e` and `%2E%2E` pass the allowlist as inside the
    catalog's tree. The request goes out, and Lakekeeper answers 401. `<catalog>//../management`
    goes out too (404). `<origin>//catalog/…` is refused.
  - `s3://lake/tenant-a/../tenant-b/<file>` passes as inside A's prefix, with `read_parquet`
    and `iceberg_scan` alike. With no secret matching it, it goes unsigned to the public AWS
    endpoint, which refuses it (403) or times out. `%2e%2e` is sent double-encoded, as a
    literal key.
  - `s3://lake/tenant-a/<A's table>/../../tenant-b/<file>` matches A's vended secret on 1.5.6
    (in a raw session that keeps it) and is signed with it. The store refuses it (403). Used
    directly, A's vended credential gets 403 on that key and on B's own.
- **Because:** the allowlist compares spellings, and neither DuckDB nor its HTTP clients
  resolve `..` before the check.
- **Class:** `discovery`.
- **Consequence:** inside the engine, the allowlist is not a bound against a crafted path.
  Nothing crosses tenants: the store refuses, because the vended credential is scoped to the
  table. For dynamic reads, D-072 means no statement can pass a path at all. Analytics SQL is
  code. Step 8 cannot probe a `..` path, because it would go out. The P0 pin
  `test_the_allowlist_resolves_no_dot_segments` shows a bump that starts resolving them.
- **Proposed row (RFC 0078):** `ASSUMED` — §3.5 states that the in-engine allowlist matches
  spellings, and that confinement by path rests on the store and the vended credential's scope.

## D-074 — A redirect from an allow-listed origin is followed without being checked again

- **Touches:** D-062, D-064, and §3.5's HTTP row.
- **RFC said:** nothing about redirects.
- **Found:** with a stub on an allow-listed path answering 302, both builds follow it: to an
  off-list host, and to a path outside the allowed directory on the same host. Each target got
  `HEAD` and `GET`, and the read returned its rows. No setting governs redirects: nothing in
  `duckdb_settings()` matches `%redirect%` or `%follow%`, on either build.
- **Because:** `httpfs` follows redirects in its HTTP client, below the allowlist check.
- **Class:** `discovery`.
- **Consequence:** there is no session setting to turn redirects off, so none is attested. A
  dynamic read cannot name a URL (D-072). The engine's own requests go to the catalog, the IdP
  and the store, and follow their redirects: those servers and the egress policy are the
  controls. The P0 pin `test_a_redirect_is_followed_past_the_allowlist` shows a bump that
  starts re-checking them.
- **Proposed row (RFC 0078):** `ASSUMED` — §3.5's HTTP row adds that the engine follows a
  redirect from an allow-listed origin unchecked, and that the egress policy bounds it.

## D-075 — Step 8 checks more refusals by effect, the class decides, and the bundle must be PEM

- **Touches:** §3.4 step 8, D-062, D-063, and battery 14.
- **RFC said:** step 8 reads the settings and checks the filesystems by effect.
- **Found:** on both builds, through the shipped session:
  - a path entry matches exactly: the token endpoint with `/x`, `?q` or `#f` added is refused;
  - a directory entry refuses its siblings (`tenant-ab`, `catalogx`). Written without its
    slash, it reads back with one;
  - only the CA bundle's exact path is readable, not a file beside it;
  - `READ_ONLY` refuses `CREATE SCHEMA lake.…` with no request.

  The message check on a refusal matched one English phrase, and 2.0 had already reworded
  other messages (D-060).
- **Because:** these are the edges of an allowlist and of a read-only attach, and none was
  attested.
- **Class:** `spec-gap`.
- **Consequence:**
  - Step 8 now also checks that these are refused: the token endpoint with a path or a query
    added, a sibling of the prefix and of the catalog's tree, a file beside the CA bundle, and
    `CREATE SCHEMA` on `lake`.
  - The exception class decides each probe. A message without the expected phrase is logged.
  - The path probes run only once external access reads back off, since on they would go out.
    The write probe runs only once `lake` reads back read-only, so it cannot reach the catalog.
  - A comment beside the allowlist records the exfiltration boundary: secrets are unreadable
    (redacted `duckdb_secrets()`, cleared `s3_*`, none persistent, `lock_configuration`), and
    each of those is attested.
  - `ca_cert_file` must hold a PEM certificate at construction, and its docs say every
    statement on the instance can read it.
  - Battery 14 adds a widened allowlist (the catalog's whole origin), which fails by effect.
- **Proposed row (RFC 0078):** `ASSUMED` — step 8 attests the allowlist's edges and the
  read-only attach by effect, by exception class.

## D-076 — `PRAGMA` and `PIVOT` get one answer on every build

- **Touches:** D-060, D-067, §4.2, and the classification tests.
- **RFC said:** `PRAGMA version` classifies as `SELECT` and passes (§4.2, on 1.5.6).
- **Found:** 1.5.6 rewrites `PRAGMA version`, typing it `SELECT` with the text
  `SELECT * FROM pragma_version();`. 2.0 keeps it as `PRAGMA`. A `PIVOT` is two statements on
  1.5.6 and one `MULTI` statement on 2.0.
- **Because:** the two builds' parsers differ.
- **Class:** `discovery`.
- **Consequence:** a `pragma_*` table function is refused as `PRAGMA` (`dynamic_read_write_refused`
  with `statement_type: PRAGMA`), so `PRAGMA version` gets that answer on both. A `MULTI`
  statement is refused as `dynamic_read_multi_statement`, so `PIVOT` gets that answer on both.
- **Proposed row (RFC 0078):** `ASSUMED` — §4.2's `PRAGMA version` is refused, on every build.
  This overrides that line of §4.2, which stays as written.

## Review findings — 2026-10-28

PR #700, after it was published. Four findings from CodeAnt, and one CodeQL alert. Two are
fixed, one is refuted, and one is kept by design. None changes a proposed row.

| # | Severity | Finding | Status |
|---|---|---|---|
| R-1 | Medium | `ca_cert_file` passed when it held only the PEM begin marker, so a truncated bundle built the client and then failed every request (CodeAnt, twice) | Fixed — OpenSSL loads the file at construction (`ssl.create_default_context(cafile=…)`), and a file it loads no certificate from is refused |
| R-2 | — | The P0 probe's local TLS server allowed TLS 1.0 and 1.1 (CodeQL `py/insecure-protocol`) | Fixed — its context sets TLS 1.2 as the minimum |
| R-3 | — | Battery 9's lock messages use `"+`, read as a literal by mistake (CodeAnt) | Refuted — the `+` quantifies the quote, which DuckDB 2 doubles (D-060); the battery passes on 1.5.6 and 2.0.0 |
| R-4 | Low | A quoted table name holding a dot, legal in Iceberg, is refused as a path (CodeAnt) | Kept — parsing binds nothing, so `"orders.v2"` cannot be told from a replacement scan of `"orders.csv"`. Refusing every `/`, `:` and `.` is D-072's fail-closed choice; the docs now say such a table cannot be read dynamically |

---

# Unit 9 · RFC 0077 P3 — surfaces onto ingress

Branch `refactor/ingress-fastapi-socketio-ws`. RFC 0077 §12 P3's bullet "moving FastAPI,
Socket.IO and the WS route onto `ingress`", against §5.7 and the P1 core in
[`execution/ingress/`](../src/forze/application/execution/ingress/). Each surface's copy of a
boundary step was set beside the `ingress` function, and a step moved only where the two
agree on every input the surface can send.

**Drift count: 1.** Eleven entries: one `drift` (D-083), six `spec-gap`, four
`discovery`. Two steps moved with no behaviour change (D-077, D-078). Three behaviour
changes landed, each in a commit of its own:
- the WS route's bind-and-run moved whole and gained metadata (D-083);
- Socket.IO's events mint metadata while its bind-and-run stays (D-086), under the same
  changelog entry as D-083;
- Socket.IO's events bind their connection's tenant (D-087), with an entry of its own.

Six steps stayed, each for the reason its entry gives.

**Socket.IO moved one step.** Its events mint their metadata through
`mint_invocation_metadata` (D-086), and they now bind the tenant the WS route already
bound (D-087). Every other step is either shared with the WS route below the execution
layer (D-084, D-085) or runs through a port that has no registry (D-086).

| Id | Surface | Step | Decision |
|---|---|---|---|
| D-077 | FastAPI | invocation-metadata minting | moved, no change |
| D-078 | FastAPI | API-key split and verification | moved, no change |
| D-079 | FastAPI | principal → tenant resolution | stays: the HTTP ladder differs |
| D-080 | FastAPI | route input validation | stays: the 422 body would change |
| D-081 | FastAPI | exposure and the sensitive refusal | stays: same rule, other wording |
| D-082 | FastAPI | bind-and-run | stays: the envelope is bound by middleware |
| D-083 | WS route | bind-and-run | moved, **behaviour change** |
| D-084 | WS route, Socket.IO | payload validation | stays: route-typed, not descriptor-typed |
| D-085 | WS route, Socket.IO | identity and tenant ladder | stays: below the execution layer |
| D-086 | Socket.IO | metadata, bind-and-run | metadata moved, **behaviour change**; run stays |
| D-087 | Socket.IO | tenant binding per command | fixed, **behaviour change** |

## D-077 — FastAPI's metadata minting is `mint_invocation_metadata`; only parsing differs

- **Touches:** RFC 0077 §5.7, the `mint_invocation_metadata` row ("the fresh-`uuid7` blocks
  in MCP and FastAPI").
- **RFC said:** the function replaces FastAPI's block.
- **Found:** it does, exactly.
  [`InvocationMetadataMiddleware._decode_metadata`](../src/forze_fastapi/middlewares/invocation.py)
  minted a `uuid7` execution id, took `X-Correlation-ID` or a fresh `uuid7`, and took
  `X-Causation-ID` or nothing. Even the minting order matches, execution id first. What
  differs is parsing, which the function leaves to its caller: HTTP ignores a malformed
  header and falls back, while `forze ops` refuses a malformed `--correlation-id` (§5.4).
- **Because:** a header is advisory client input, and a script's argument is a bug when it
  is wrong. Both readings are the surface's, not the core's.
- **Class:** `discovery`. The parsing split only shows once the second consumer exists.
- **Consequence:** `_decode_metadata` keeps its name and its header parsing, and calls
  `mint_invocation_metadata`. No behaviour change.

## D-078 — FastAPI's API-key path keeps its blank check, then calls `authenticate_api_key`

- **Touches:** RFC 0077 §5.7, the `authenticate_api_key` row ("FastAPI's copies later"), and
  "As built (P1)", which made `api_key_credentials` public for this move.
- **RFC said:** the function replaces FastAPI's copy.
- **Found:** the split agrees: `_split_authorization(raw, sep=":")` and
  `api_key_credentials` strip, then split on the first colon, and take a key with no colon
  whole. The order differs. `authenticate_api_key` resolves the authn port and then refuses a
  blank key. FastAPI checks for a blank header first, and returns no identity when the
  ingress is not `required`, an outcome the core function does not have.
- **Because:** an optional header is an HTTP notion. The CLI and MCP always hold a key.
- **Class:** `spec-gap`. Knowable from
  [`resolvers.py`](../src/forze_fastapi/security/resolvers.py).
- **Consequence:** `_resolve_header_api_key_authn` keeps its blank and `required` check and
  then calls `authenticate_api_key`. A key past that check is never blank, so the two orders
  cannot be told apart. `_split_authorization` lost its `sep` parameter, since only the
  bearer split is left. Its colon cases left `test_authorization_split.py`, and
  `TestApiKeyCredentials` in `test_ingress.py` covers them. No behaviour change.

## D-079 — FastAPI's tenant ladder stays: it drops a tenant the ingress refuses

- **Touches:** RFC 0077 §5.7, the `resolve_principal_tenant` row ("FastAPI's copies later"),
  and "As built (P1)" (`tenant_request_unverifiable`, `tenant_mismatch`).
- **RFC said:** FastAPI's `resolve_tenant_identity` moves later.
- **Found:** the two agree only on the resolver call. Past it,
  [`resolve_tenant_identity`](../src/forze_fastapi/security/resolvers.py) does four things
  the ingress function does not:
  - it runs for an anonymous request, which has no principal;
  - it honours `trust_tenant_header`, the gateway fallback;
  - it drops an `X-Tenant-Id` that nothing vouches for, and the request runs with no tenant.
    The ingress function refuses the same request, with `tenant_request_unverifiable` when
    there is no resolver and `tenant_mismatch` when the resolver finds no tenant;
  - it ignores a malformed header, where the ingress takes a parsed `UUID`.
- **Because:** the ingress refusal was written for a caller who names a tenant on purpose,
  the CLI's `--tenant`. An HTTP client may send the header out of habit, and today that
  request succeeds.
- **Class:** `spec-gap`. §5.7 listed FastAPI's copy as a later move without comparing it.
- **Consequence:** left as is. Adopting the ingress function would turn requests that run
  with no tenant today into 401s and 400s, and close no gap: a dropped header binds nothing.
  Issue #666, where an ambiguous multi-membership principal resolves to no tenant, changes
  what the resolver returns and reaches both ladders unchanged. Nothing here touches
  `forze_identity/tenancy/`.
- **Proposed row (RFC 0077):** `ASSUMED` — HTTP keeps its own tenant ladder. The ingress
  refusal of an unverifiable requested tenant applies where the caller names the tenant
  explicitly, and an advisory `X-Tenant-Id` stays dropped, not refused.

## D-080 — FastAPI's route validation stays: moving it changes every 422 body

- **Touches:** RFC 0077 §2's first table row. It lists the MCP, Socket.IO, WS and agent-tool
  copies, but not FastAPI's
  [`validate_payload`](../src/forze_fastapi/routes/_attach.py).
- **RFC said:** nothing about FastAPI's copy.
- **Found:** `validate_payload(dto_type, data, op)` validates the DTOs that path, query and
  multipart endpoints assemble by hand; FastAPI validates a request body itself. It differs
  from `validate_operation_input` in three ways:
  - it takes a DTO type, because an endpoint builder holds no descriptor;
  - its rejection is `Invalid input for operation '<op>'`, with the default code
    `core.validation`;
  - it asks pydantic for no `url`, `input` or `ctx` before sanitizing. The ingress keeps
    each row's `url`.

  On unknown names they agree: FastAPI leaves them to the DTO's `extra` policy, which is
  `forbid_unknown=False`.
- **Because:** the copy predates the core and was shaped by the endpoint builders.
- **Class:** `discovery`. The `url` difference only shows when the two are compared.
- **Consequence:** left as is. Moving it would add a `url` to every error row of these 422s
  and close no gap, since both drop the input and the echoing messages.

## D-081 — FastAPI's sensitive refusal stays: the same rule, worded for routes

- **Touches:** RFC 0077 §2's second table row (`_attach.py:926`) and §5.2 ("now in one
  place").
- **RFC said:** a sensitive operation is refused on every generated surface, and the rule
  lives in one place.
- **Found:** `attach_operation_routes` already applies the same predicate as
  `refuse_sensitive` (`descriptor is not None and descriptor.sensitive`), at attach time.
  It runs inside the per-binding loop, after the path checks, and names the namespace.
  `refuse_sensitive` words its message `Refusing to register <surface>s`. Exposure itself does
  not map at all: routes are chosen by binding tables and an `include` set, not by
  `include_writes`.
- **Because:** HTTP has its own projection, so `select_operations` has nothing to select.
- **Class:** `spec-gap`.
- **Consequence:** left as is. Calling `refuse_sensitive` per binding would change only the
  refusal's text and drop the namespace from it. P1 made the same call for MCP's schema and
  resource-template refusals (`forze_mcp/schemas.py`, `resource_templates.py`), which keep
  their own wording.

## D-082 — FastAPI's bind-and-run does not map onto `invoke_at_ingress`

- **Touches:** RFC 0077 §2's third table row ("FastAPI middleware plus `_operation_runner`").
- **RFC said:** the route's bind-and-run is a copy of `invoke_at_ingress`.
- **Found:** HTTP binds the envelope in two middlewares, around the whole ASGI app. The
  invocation middleware binds metadata, idempotency and deadline, and echoes the ids in the
  response headers. The security middleware binds identity. `_operation_runner` only calls
  `run_operation`. `invoke_at_ingress` binds everything around one call, and it binds a
  `None` idempotency key on purpose, which would mask the key the middleware bound.
- **Because:** the envelope belongs to the whole request, not to one call: the ids go back in
  the response headers and sit in the log fields of everything the request runs.
- **Class:** `spec-gap`.
- **Consequence:** left as is.

## D-083 — The WS route ran commands with no invocation metadata; it now uses `invoke_at_ingress`

- **Touches:** RFC 0077 §2's third table row, "Mint metadata, bind identity, run", which
  lists the WS route (`forze_fastapi/realtime/ws.py:780`) among its copies.
- **RFC said:** the WS route is a copy of that sequence, so it mints metadata.
- **Found:** a `cmd` frame bound identity, the connection's admission, the idempotency key
  and the deadline, then called `run_operation`, but bound no `InvocationMetadata`. The
  middlewares pass the socket's scope through, so nothing ambient had one. Its logs and
  spans carried no execution or correlation id, and its integration events had none
  (`execution/outbox/enrichment.py`). That contradicts two docstrings: the module's ("the
  same frozen-registry discipline as HTTP") and the invocation middleware's, whose
  `allowed_websocket_paths` lists routes "which bind their own per-frame envelope".
- **Because:** the route was written without the metadata step, and nothing failed without
  it, because the readers treat missing metadata as `None`.
- **Class:** `drift`. §2 counted the route as a copy that mints metadata, and it was built
  otherwise. The route predates the RFC, so the RFC's account was wrong as well as the code.
- **Consequence:** adopted, as a **behaviour change** in its own commit, with a `Fixed`
  entry and a test that failed first (`test_realtime_ws_metadata.py`). The frame calls
  `invoke_at_ingress` with `mint_invocation_metadata()`, the connection's identity, its
  idempotency key and its deadline. The admission stays bound around the call, because the
  ingress has no parameter for it. It is not a security fix: no check depended on the
  metadata. A frame-supplied correlation id was not added.
- **Proposed row (RFC 0077):** `ASSUMED` — every governed invocation runs with its own
  `InvocationMetadata`, a duplex command frame included. A connection is not an invocation.

## D-084 — Realtime payload validation is typed by the route, not by the descriptor

- **Touches:** RFC 0077 §2's first table row (Socket.IO `_parse_payload`, the realtime WS
  route).
- **RFC said:** both are copies of `validate_operation_input`.
- **Found:** both call `RealtimeCommandRoute.parse_payload`, which validates against the
  route's own `payload_type` through a `TypeAdapter`. Any JSON value can arrive there, not
  only an object. The ingress function takes a descriptor and a mapping. Sanitizing is
  already shared: both use `sanitize_pydantic_errors` and keep their own codes
  (`realtime_invalid_payload`, `socketio.invalid_payload`).
- **Because:** a realtime route declares its wire type separately from the operation's input
  type, so one shared declaration serves both duplex transports.
- **Class:** `spec-gap`.
- **Consequence:** left as is on both surfaces.

## D-085 — The realtime identity and tenant ladder sits below the execution layer

- **Touches:** RFC 0077 §5.7 ("Integrations sit below that layer and cannot import it").
- **RFC said:** `ingress` lives in the execution layer.
- **Found:** both duplex transports authenticate through `resolve_realtime_identity` and
  `_tenant` in
  [`integrations/realtime/auth.py`](../src/forze/application/integrations/realtime/auth.py).
  The import-linter contract "Layered `forze.application` module architecture" puts that
  module below `execution`, so it cannot import `ingress`. The ladder is token-only and never
  takes a requested tenant. With none requested, `_tenant` answers what
  `resolve_principal_tenant` would.
- **Because:** the ladder is shared by the Socket.IO and WS resolvers, which is the reason it
  lives in the kernel.
- **Class:** `discovery`.
- **Consequence:** left as is. The ladder's answers agree, so resolution owes no parity
  work. Whether each command then *binds* the resolved tenant is a separate question, and
  Socket.IO did not (D-087).

## D-086 — Socket.IO's events now mint metadata; the run cannot reach `invoke_at_ingress`

- **Touches:** RFC 0077 §2 ("Socket.IO's event path … calls the resolved operation
  directly, not through `run_operation`") and §12 P3.
- **RFC said:** Socket.IO moves onto `ingress` later.
- **Found:** `ForzeSocketIOAdapter` takes an `operation_resolver`, documented as
  `registry.resolve`, and calls the handler it returns. That handler runs the full plan:
  authz, tenancy, read-only enforcement and deadline. It skips `run_operation`'s trace
  records and binds no metadata. The adapter never holds a registry, and
  `invoke_at_ingress` needs one.
- **Because:** the adapter's public shape predates the registry entry point.
- **Class:** `discovery`.
- **Consequence:** split in two.
  - **The metadata is adopted**, as a **behaviour change** in its own commit, under the same
    `Fixed` entry as D-083, with a test that failed first (`test_routing_metadata.py`).
    `_dispatch_event` binds `mint_invocation_metadata()` with `bind_metadata` around the
    resolved handler's run, beside the session identity and the admission, so the two duplex
    transports agree on metadata (the tenant is D-087). The `operation_resolver` API is
    unchanged. The event's
    metadata replaces any bound around it for the event's duration; a handler that binds its
    own inside still wins.
  - **The bind-and-run move stays demand-gated.** It needs a public API decision, such as a
    `registry=` on the adapter, which is not a refactor.
- **Proposed row (RFC 0077):** `ASSUMED` — Socket.IO moves onto `invoke_at_ingress` only
  with a registry-backed adapter, on a named consumer, as the rest of P3 is. Until then it
  mints each event's metadata as the WS route does.

## D-087 — Socket.IO's command events bound no tenant; they now bind the connection's

- **Touches:** RFC 0077 §2 ("Socket.IO's event path … binds identity but no
  `InvocationMetadata`"). Unlisted: the tenant.
- **RFC said:** the event path binds identity, and nothing about the tenant.
- **Found:** `attach_realtime_connection` resolves the principal and the tenant at connect,
  and stores the connection on the session under `CONNECTION_SESSION_KEY`. `_dispatch_event`
  bound only `bind_identity(authn=...)`, which sets the tenant to `None`. So a tenant-aware
  operation on a tenanted connection failed `tenant_required`. Replay and ack on the same
  connection did bind the tenant (`_bind_connection`), and the WS route binds it per frame.
  The branch's review found this, not the inventory: D-085 compared how the tenant is
  resolved, not whether it is bound.
- **Because:** the routing module predates `attach_realtime_connection`, and its docstring
  left tenant resolution to the `context_factory`.
- **Class:** `spec-gap`.
- **Consequence:** fixed, as a **behaviour change** in its own commit, with its own `Fixed`
  entry and a test that failed first (`test_command_tenant.py`). The event binds the stored
  connection's tenant with the identity. `CONNECTION_SESSION_KEY` moved to `routing` to
  avoid a circular import, and the package still exports it. A connection authenticated by
  an `identity_resolver` stores no connection, so its events still bind no tenant. No
  security fix is claimed: tenant-aware stores and `TenantRequired` fail closed without a
  tenant.
- **Proposed row (RFC 0077):** `ASSUMED` — a duplex command binds the identity and the
  tenant its connection resolved, on every transport.

**Out of scope, noted.** Neither duplex transport checks its command table against the
catalog at attach time, so an unknown operation raises `internal` at the first call. Neither
refuses a sensitive operation. These are hand-declared routes, which the sensitive rule (§5.2,
generated surfaces) does not cover, and no copy of a boundary step is involved.

## Decision-row outcomes — 2026-11-04 (RFC 0077)

The maintainer accepted D-079, D-083, D-086 and D-087 as proposed, now RFC 0077 §11 rows 18 to
21. D-083 is `drift` from §2's account of the WS route, accepted as a departure from it: §2
stands as written, and row 19 overrides it. The other seven entries proposed no row.

| RFC | Row | Outcome | Grade | Decision | From |
|---|---|---|---|---|---|
| 0077 | 18 | Accepted | `ASSUMED` | HTTP keeps its own tenant ladder; the ingress refusal applies where the caller names the tenant, and an advisory `X-Tenant-Id` stays dropped | D-079 |
| 0077 | 19 | Accepted, **as a departure** | `ASSUMED` | Every governed invocation runs with its own `InvocationMetadata`, a duplex command frame included | D-083 (drift) |
| 0077 | 20 | Accepted | `ASSUMED` | Socket.IO moves onto `invoke_at_ingress` only with a registry-backed adapter, on a named consumer; until then it mints each event's metadata | D-086 |
| 0077 | 21 | Accepted | `ASSUMED` | A duplex command binds the identity and the tenant its connection resolved, on every transport | D-087 |

---

---

# Unit 10 · RFC 0077 P3 — CLI items

Branch `feat/ops-cli-p3`. RFC 0077 (operation CLI, ✅ Complete for P1 and P2) §12 P3, the
three `forze ops` items the maintainer named a demand for on 2026-10-27: typed flags for flat
scalar inputs, a JSONL batch in one runtime scope, and shell completion of operation names.
The FastAPI / Socket.IO / WS moves onto `ingress` (Unit 9), the boundary-wide
`commit_ambiguous` question (Unit 11) and the surface field (RFC 0079) are their own changes.

**Drift count: 0.** Seven entries, all `spec-gap`: §12 named the three items and §5.9 and §8
gave them one sentence each, so every rule below was knowable before code and none was
settled. One entry amends a graded row (decision 15); three are close-outs for the `LOCKED`
rows a batch touches (decisions 9, 10 and 12), folded into D-092 and D-093.

## D-088 — Decision 15 gives way to §12's demand gate for three items

- **Touches:** RFC 0077 decision 15 (`ASSUMED`): "No typed flags, JSONL batch, remote mode, or
  surface field in this RFC." And §12, whose P3 list names the same items as demand-gated.
- **RFC said:** both, and they read differently: decision 15 keeps the items out of the RFC,
  while §12 keeps them in it, gated on a named consumer.
- **Found:** the maintainer named the consumer for three of them. Building them as P3 of this
  RFC follows §12 and contradicts decision 15 as worded.
- **Because:** decision 15 was written for the first version, and its "in this RFC" says more
  than that.
- **Class:** `spec-gap`.
- **Consequence:** built here, recorded in §5.8 "As built (P3)". Remote mode and the surface
  field stay out.
- **Proposed row (RFC 0077):** amend decision 15, `ASSUMED` — no remote mode or surface field in
  this RFC. Typed flags for flat scalar inputs, the JSONL batch and shell completion shipped in
  P3 on a named demand.

## D-089 — Typed flags: flat scalars only, all or none, validated as strings

- **Touches:** RFC 0077 §5.9 and §8, which defer "the flat-scalar case … using the flat
  signature MCP already synthesises"; decision 13 (`ASSUMED`); decision 5 (`LOCKED`). The
  parse model, the scalar set and option collisions are unlisted.
- **RFC said:** typed flags for a flat-scalar input, from MCP's flat signature.
- **Found:** MCP's signature is one parameter per field of any annotation, and FastMCP derives
  the schema from it, so it maps a list or a model as readily as a string. It is also behind
  the `mcp` extra (§5.9). So
  [`flags.py`](../src/forze_cli/ops/flags.py) checks each field itself. With `Annotated` and
  `Optional` stripped, a field must be `str`, `int`, `float`, `Decimal`, `UUID`, `date` (so
  `datetime`), an `Enum` of strings, an `IntEnum`, or a `Literal` of strings; a `bool` is a
  `--name` / `--no-name` switch. Three shapes came back from probing pydantic: a non-string
  `Literal`, like a plain enum with non-string values, never validates from a string (`"2"` is
  not `Literal[2]`, `"1"` not `Code.ONE = 1`), while an `IntEnum` coerces as `int` does; and a
  union of two scalars keeps a string a string. The first two and the union are out.
- **Built:** Typer's options are static, and the flags depend on the operation, which Click
  has not read when it parses. `call` sets `allow_extra_args` and `ignore_unknown_options` and
  parses `ctx.args` against the field table. Click claims `call`'s own options first, so a
  `timeout` field could never be set by `--timeout`. Refusing the call option at run time would
  change P2 behaviour, and prefixing every flag would make every flag worse. Instead, an input
  takes no flags at all when a field is spelled like a call option (`CALL_OPTIONS`, which a
  test pins to the command) or two fields share a spelling (`no_x` beside a switch `x`). A
  call option then never changes meaning with the operation.
  - Values stay the strings typed. The raw object goes through
    `validate_operation_input(..., forbid_unknown=True, by_name=True)`; `by_name` because the
    flags spell field names, and an alias-only field would otherwise be refused as unknown.
  - Decision 13 is extended, not departed from: an input declaring a secret takes no flags,
    and flags given to it are refused as `cli_inline_secret`. Decision 5 concerns the
    identity's key and still holds: `call`'s own options carry none
    ([`test_ops_call.py`](../tests/unit/test_forze_cli/test_ops_call.py),
    `test_no_option_takes_a_key_on_argv`).
- **Because:** a partial mapping makes the contract depend on each input's shape, the reason
  §5.9 gave for deferring. All or none keeps the dependence to one question that `describe`
  answers.
- **Class:** `spec-gap`.
- **Consequence:** `describe` lists the flags or says why there are none (`typed_flags` in
  `--json`). A value that starts with `--` needs `--field=VALUE`; a bare one is refused,
  since a forgotten value would swallow the next flag, a misspelt one included. A float flag accepts `nan` exactly as `--input` accepts the
  string `"nan"`: flags match `--input`'s string form, and only the JSON literal `NaN` is
  refused there. Values on argv are visible to `ps` and shell history; the docs send any
  sensitive value that is not a declared secret to `--input @PATH`.
- **Proposed row (RFC 0077):** `ASSUMED` — an input takes typed flags only when every field is a
  scalar or an optional one, it declares no secret, and no flag shares a spelling with a call
  option or another flag. Otherwise it takes none. The flags build the raw object for the
  shared validation, read by field name.

## D-090 — An unknown option after `OP` is an error object, not Click's usage text

- **Touches:** RFC 0077 §5.5, whose first table row makes argument parsing Click's usage text
  on stderr with nothing on stdout; decision 8 (`ASSUMED`).
- **RFC said:** a parse error exits 2 with Click's usage text.
- **Found:** under D-089's parse model, Click hands every option it does not know to the
  command, a misspelt call option included. Only the loaded declaration can tell a typo from a
  typed flag, and once it has loaded, decision 8 owes an error object.
- **Class:** `spec-gap`. It follows from the parse model, which was a design choice.
- **Consequence:** still exit 2, now as `cli_malformed_flags`, `cli_flags_unsupported` or
  `cli_input_not_accepted`. The last two name the first flag ("`--timout` is no call option
  either"), so a typo is recognisable. A malformed value of a known option is still Click's
  usage text. A script matching exit 2 sees no change; stdout is no longer empty there.
- **Proposed row (RFC 0077):** `ASSUMED` — an option `call` does not have is read as a typed
  flag, and its refusal is an error object with exit 2.

## D-091 — `--batch` writes one JSON line per call

- **Touches:** decision 8 (`ASSUMED`): exactly one JSON document on stdout. §8 named a batch
  mode ("many inputs, one scope") and nothing else.
- **RFC said:** one document per invocation.
- **Built:** with `--batch`, stdout is JSONL, one line per input line that ran, in order, each
  flushed as its call finishes. A line is `{"line": N, "result": …, "execution_id": …,
  "correlation_id": …}` or the error object with `"line": N`.
  - The result is nested under `result` because the exit code no longer says whether a given
    line succeeded.
  - `line` is the physical input line, blank lines skipped, so a reader can resume from it.
  - Every line has its own `execution_id`. All share the batch's `correlation_id`, the one
    given or one minted, and the `--causation-id` if given.
  - A refusal of the whole batch is one error object without `line`: a conflicting option, an
    unreadable file, a runtime that fails to build or start, or a signal during startup.
- **Class:** `spec-gap`.
- **Consequence:** decision 8 holds unchanged without `--batch`.
- **Proposed row (RFC 0077):** `ASSUMED` — with `--batch`, stdout carries one JSON line per call
  that ran, numbered by its input line, its value under `result` or `error`. A refusal of the
  whole batch is one error object without a line number.

## D-092 — A batch is validated whole, stops at its first failure, and takes no key

- **Touches:** decisions 9 and 12 (`LOCKED`); §5.6 step 3 ("None of this builds a runtime").
  Unlisted: when lines are validated, stop or continue, the batch's exit code, the key.
- **Built:**
  - Lines end at `\n` only, with one trailing `\r` dropped: `str.splitlines` also splits at
    U+2028 and U+0085, which JSON allows raw inside a string.
  - Every line is read and validated before the runtime is built, as one call's input is. A
    malformed or invalid line is the only line written, and nothing runs, so a typo on line
    900 cannot leave 899 lines applied. The whole input is held in memory to allow that; a
    `shortcut:` comment in `_batch_calls` names the limit.
  - The first failure stops the batch, and its exit code, computed as for one call, is the
    batch's. There is no continue-on-error flag: nobody asked for one, and stopping is the safe
    default when later lines may depend on earlier ones.
  - `--idempotency-key` is refused as `cli_option_conflict`. One key would replay the first
    line's result for every identical line and refuse every other line as a conflict. A
    per-line key needs an envelope around each input, so it is left for a named demand.
    `--pretty` is refused too: an indented document is not a line.
- **Because:** the RFC named the mode and none of its rules.
- **Class:** `spec-gap`.
- **Consequence:** without a key, a batch is repeatable only when its operation is a query. A
  retryable failure exits 75 from a query batch and 69 from a command batch. Close-out for
  decision 9 (`LOCKED`): 75 still means safe to repeat as is, since re-running a query batch
  repeats only queries, and a command batch can never exit 75. Close-out for decision 12
  (`LOCKED`): compliant; under `--batch` the key is refused outright.
- **Proposed row (RFC 0077):** `ASSUMED` — a batch validates every line before building the
  runtime and stops at the first failure with that line's exit code. It refuses
  `--idempotency-key` and `--pretty`.

## D-093 — A signal stops a batch after the line in flight

- **Touches:** decision 10 (`LOCKED`) and §5.6's two-signal shape, written for one call.
- **Built:** the shape applies to the line in flight. The first signal arms the grace timer;
  the line finishes with its own document, or a second signal or the expired grace cancels it
  into `interrupted` or `commit_ambiguous`, exactly as one call. No line starts after a
  signal. With lines left unrun, the batch exits 128 plus the signal number. When the signal
  came during the last line and that line finished, the batch exits by its own outcome, as one
  call does. Each line resets the commit flag on entry, so an earlier line's commit never reads
  as the current one's. Each line also enters and leaves its own metadata, identity, tenant,
  idempotency and deadline bindings, and verifies its key again: a key revoked by line 1 refuses
  line 2, and nothing stays bound after the batch (`test_ops_batch.py`).
- **Class:** `spec-gap`.
- **Consequence:** close-out for decision 10 (`LOCKED`): a line cancelled after its commit
  point still reports `commit_ambiguous`, and no line is reported safe when its commit may
  have landed. The exit code alone says whether lines went unrun; stdout says which ran.
- **Proposed row (RFC 0077):** `ASSUMED` — a signal stops a batch after the line in flight,
  which gets one call's grace and cancellation. With lines left unrun, the batch exits 128
  plus the signal number.

## D-094 — Completion loads the declaration quietly and never builds a runtime

- **Touches:** decision 11 (`ASSUMED`): `list` and `describe` never build a runtime. Completion
  itself is unlisted.
- **Built:** `OP` completes after `describe` and `call` through Typer's `autocompletion`, from
  `--app` (when it comes before `OP`), `FORZE_OPS_APP`, or the declaration `build_ops_cli`
  bound. Loading runs with `sys.stdout`, `sys.stderr` and descriptors 1 and 2 discarded, and
  any failure, `SystemExit` included, completes nothing: the shell reads stdout as candidates
  and prints stderr under the prompt. The root app already
  offered Typer's `--install-completion` and `--show-completion`, and keeps them.
- **Class:** `spec-gap`.
- **Consequence:** every TAB imports the application module, as `list` does, so its import side
  effects run at completion time too (§9, "Import side effects").
- **Proposed row (RFC 0077):** `ASSUMED` — completion loads the declaration as `list` does,
  builds no runtime, and offers nothing, silently, when the declaration cannot load.

## Review findings — 2026-10-28

PR #692. Three findings from CodeRabbit and CodeAnt, all fixed. R-1 amends D-089's
consequence in place; no proposed row changes.

| # | Severity | Finding | Status |
|---|---|---|---|
| R-1 | Medium | A flag that needs a value took the next token unless it was one of the input's flags, so `--title --tilte` ran the operation with the title `--tilte` (CodeRabbit) | Fixed — any next token that starts with `--` is refused; `--title=--tilte` still spells that value |
| R-2 | Medium | A batch of blank lines built the runtime and ran its startup and shutdown with nothing to call (CodeAnt) | Fixed — an empty batch exits 0 after the key and the runtime profile are checked, and never enters the runtime's scope |
| R-3 | Low | The app-author skill said every flat-scalar input takes typed flags, though a secret field or a colliding spelling disables them (CodeAnt) | Fixed — it says "usually" and points at `describe` |

Each fix was checked against its own removal.

## Decision-row outcomes — 2026-11-04 (RFC 0077)

The maintainer accepted D-088 to D-094 as proposed, now RFC 0077 §11 rows 22 to 28. D-088
amends decision 15. A graded row's text is not edited, so row 15 stands as written and row 22
overrides it.

| RFC | Row | Outcome | Grade | Decision | From |
|---|---|---|---|---|---|
| 0077 | 22 | Accepted, **amends decision 15** | `ASSUMED` | No remote mode or surface field in this RFC; typed flags, the JSONL batch and shell completion shipped in P3 on a named demand | D-088 |
| 0077 | 23 | Accepted | `ASSUMED` | Typed flags only when every field is a scalar or an optional one, no secret is declared and no spelling collides; otherwise none | D-089 |
| 0077 | 24 | Accepted | `ASSUMED` | An option `call` does not have is read as a typed flag, refused as an error object with exit 2 | D-090 |
| 0077 | 25 | Accepted | `ASSUMED` | With `--batch`, one JSON line per call that ran, numbered by its input line; a whole-batch refusal is one error object without a line | D-091 |
| 0077 | 26 | Accepted | `ASSUMED` | A batch validates every line before building the runtime, stops at the first failure, and refuses `--idempotency-key` and `--pretty` | D-092 |
| 0077 | 27 | Accepted | `ASSUMED` | A signal stops a batch after the line in flight; with lines left unrun, it exits 128 plus the signal number | D-093 |
| 0077 | 28 | Accepted | `ASSUMED` | Completion loads the declaration as `list` does, builds no runtime, and offers nothing, silently, when it cannot load | D-094 |

---

# Unit 11 · RFC 0077 P3 — commit ambiguity at every boundary

Branch `feat/commit-ambiguous-boundaries`. RFC 0077 §12 P3, the last code item: whether a
cancellation after the commit point should report `commit_ambiguous` at every boundary, not
only the CLI (§5.6). The decision is recorded in §5.6 "As built (P3)".

**Drift count: 0.** Three entries: two `discovery`, one `spec-gap`. The RFC left the question
open on purpose, so the decision itself is an entry rather than a departure.

**Already true, so no entry.** A cancel that lands inside a transaction's commit, or inside
its shielded post-commit drain, was already converted to `commit_ambiguous` by the
transaction scope on every surface (§5.8 P2 note). The open window was only a cancel after
the scope had exited: in an outer hook, a dispatched operation, or after a nested operation's
root transaction committed.

## D-095 — Every boundary records a late cancel; only the CLI and the saga executors convert it

- **Touches:** RFC 0077 §5.6 (last paragraph), §12 P3, decision 10.
- **RFC said:** reading the flag at the CLI boundary "keeps the CLI correct without changing
  how cancellation behaves everywhere else", and whether other boundaries need the same check
  is left to §12.
- **Found:** each other boundary has a reason to keep the raw cancel.
  - HTTP routes, MCP, Socket.IO and WS commands are cancelled by a client that left or by a
    server shutdown. No one is left to read a converted error, and uvicorn's shutdown and the
    receivers' task groups need the cancel to propagate.
  - The durable runner, Temporal and Inngest read the raw cancel to name its cause.
  - The saga executors already convert, at their own boundary, because they own the journal.

  So the only safe change is to make the outcome visible. `ResolvedOperation.__call__`, the
  top-level boundary every surface reaches, now logs a `commit_ambiguous` warning and adds a
  `forze.commit_ambiguous` span event when a cancel arrives with the flag set. It then
  re-raises the cancel unchanged. Socket.IO and Inngest call the resolved operation without
  `run_operation`, so the record could not live in `run_operation` itself.
- **Because:** the CLI can convert because it owns both its process and its result channel.
  No other boundary owns both.
- **Class:** `discovery`. The answer depended on each boundary's cancel semantics, which the
  RFC deliberately did not survey.
- **Consequence:** the P2 contract is unchanged: the flag survives the cancel, every reader
  resets it on entry, and the CLI keeps converting. A nested operation records nothing, and
  its top-level caller records once.
- **Proposed row (RFC 0077):** `LOCKED` — a cancel after the commit point is converted to
  `commit_ambiguous` only by a boundary that owns its process and result channel (the CLI)
  or its journal (the saga executors). Every other boundary records it at the top-level
  operation boundary, with a warning log and a span event, and re-raises the cancel.

## D-096 — The durable runner cannot read the commit flag; the record has to be emitted inside the body

- **Touches:** RFC 0077 §5.6. Unlisted: boundaries that run the operation on another task.
- **RFC said:** nothing. The CLI pattern assumes the boundary reads `commit_started()` on the
  task the operation ran on.
- **Found:** the self-hosted durable runner runs the body with `asyncio.ensure_future`, so the
  body gets a copy of the context. A flag the body's transaction sets never reaches the
  runner's frame. The runner names a cancel's cause by which watcher fired: a lease reclaim,
  an operator cancel, or `max_run_duration`. Any other cancel, a drain's included, propagates
  raw and writes no terminal state. The row stays `RUNNING`, and recovery re-claims it. That
  re-run can apply a committed operation twice, so ambiguity matters more here than on any
  request surface.
- **Because:** `ContextVar` writes on a child task stay on the child.
- **Class:** `discovery`.
- **Consequence:** a reader at each surface, as the CLI does it, cannot work here. This is why
  the record lives at the operation boundary, which runs on the body's own task. Making the
  re-run safe stays the job of an idempotency key, an inbox, or a saga journal.
- **Proposed row (RFC 0077):** none. D-095's row covers it.

## D-097 — A read-only root transaction marks the commit point too

- **Touches:** RFC 0077 §5.6 and decision 10. Also `TransactionContext.scope` and the
  deadline classification in `ResolvedOperation._run`.
- **RFC said:** "a cancel after the commit point reports `commit_ambiguous`", on the reading
  that a commit may have landed.
- **Found:** the scope called `mark_commit_started()` for every root transaction, read-only
  ones included (`src/forze/application/execution/context/transaction.py`, at the end of the
  root's body). Probed: after `tx.scope(route, read_only=True)` exits, `commit_started()` was
  `True`. So a query that is cancelled after its read reported `commit_ambiguous` on the CLI
  (exit 1, not 130 or 143). A query whose deadline fires after its read got the same report,
  and so did the new record. That error is not retryable, so a caller refused to retry a
  read.

  A plain gate on `read_only` would not be safe, because a `read_only` root does not always
  stop a write. Each manager that reports `TxCapabilities`, with its evidence:
  - **Postgres** enforces it only for a root `BEGIN … READ ONLY`
    (`src/forze_postgres/adapters/txmanager.py:115-126`). Integration tests pin the refusal
    (`test_pg_txmanager.py::test_transaction_per_call_read_only_rejects_writes`,
    `test_pg_transaction_options_leak.py::test_read_only_tx_still_rejects_writes`).
    Inside a client transaction opened outside forze, the client turns the root into a
    savepoint. A savepoint cannot be `READ ONLY`, and a write there lands
    (`test_pg_txmanager.py::test_read_only_is_enforced_only_by_a_read_only_begin`).
  - **`MockStrictTxManagerAdapter`** and **`MockJournalTxManagerAdapter`**, the mock's
    default, enforce it for a root they open. Each sets the read-only flag only at its own
    root (`tx.py:231`, `tx.py:350`), and every participating store's write checks it through
    `ensure_mock_tx_writable` (`tx.py:78`), raising `read_only_tx`. A scope nested in an outer
    read-write transaction inherits that transaction's flag, so a write there lands.
  - **`MockTxManagerAdapter`** (`transactions="none"`) is a no-op and lets the write through.
  - **Mongo** accepts the flag and does not enforce it
    (`src/forze_mongo/adapters/txmanager.py:73-76`).
  - **Firestore** does the same (`src/forze_firestore/adapters/txmanager.py:63-65`).
  - **Neo4j** does the same (`src/forze_neo4j/adapters/txmanager.py:75-77`).

  No other manager in `src/` reports `TxCapabilities`.

  The forze-level guard does not close the gap. `_refuse_if_read_only`
  (`src/forze/application/contracts/deps/keys.py:41-45`) checks whether the *operation* is
  read-only (`QUERY`), not the transaction. Its own docstring (`keys.py:64-66`) says
  `forze.testing.unguarded`, direct resolution and `backend_of` all bypass it. Two writes
  therefore commit unrefused on Mongo, Firestore or Neo4j, and inside a savepoint root:
  - a command that opens `ctx.tx_ctx.scope(route, read_only=True)` and writes through its
    command port, which nothing guards outside a `QUERY`;
  - a `QUERY` that reaches a write port through one of those bypasses.

  If the mark skipped those roots, a deadline or a cancel after either write would come back
  as `deadline_exceeded` or `interrupted`, although the write landed. That is the duplicate
  decision 10 forbids. In a real read-only `BEGIN`, or a mock root opened read-only, the
  store refuses the write whatever path reached it.
- **Because:** the mark predates any reader that cared which transactions can write.
  `read_only` is a hint on four of the seven managers that report capabilities, and on the
  other three it is enforced only for a root they open themselves.
- **Class:** `spec-gap`. Both the scope and the managers were readable when §5.6 was written.
- **Consequence:** implemented, fail-closed, as a question about the transaction actually
  opened. A new opt-in protocol, `ReadOnlyAware`, has one method, `read_only_enforced()`
  (`src/forze/application/contracts/transaction/ports.py:217`). The scope asks it just
  before the commit and skips the mark only when four things hold (`transaction.py:463`):
  - the root is read-only;
  - it is the only route a finished nested scope entered;
  - no after-commit callback is queued;
  - the answer is exactly `True`.

  Skipping the mark also skips the commit-time `commit_ambiguous` conversion. The answers:
  - **Postgres** answers from a per-task record in the kernel client
    (`kernel/client/read_only_root.py`). The manager opens the record only for a root
    `BEGIN … READ ONLY` (`txmanager.py:138`), and a nested savepoint shares it.
  - **The strict and journal mocks** answer from the flag `ensure_mock_tx_writable` refuses
    on (`tx.py:193`, `tx.py:298`).
  - **Mongo, Firestore, Neo4j and the no-op mock** do not implement the protocol, so they
    mark as before.

  On Postgres and the default mock, a query whose read-only root is the only transaction
  it entered now reports `deadline_exceeded` (CLI exit 6) or `interrupted` (130 or 143).
  Every other case still reports `commit_ambiguous`.

  How the design got here, all before publish:
  - **Manager-wide flag.** The first cut put `TxCapabilities.read_only_enforced` on the
    manager. Review found that it claimed enforcement for a savepoint root, so it became
    the per-transaction question.
  - **Nested root on another route.** A fresh-eyes review found two more ways a write could
    commit while the answer stayed yes. Here a nested scope on a second route with the same
    scope key (two Postgres clients under `"postgres"`) calls that manager's
    `transaction()`. That client is not in a transaction, so it opens an independent
    `BEGIN` and commits, and nested scopes never mark. The fix: the root records every
    route a nested scope enters (`transaction.py:380`, `:422`), and skips only while it
    holds the root's own route alone.
  - **`detached()` statements.** `PostgresClient.detached()` resets the client's depth, so
    its statements autocommit beside the root. The fix: `detached()` clears the record on
    entry (`client.py:693`). So does any write-capable root opened by any Postgres client
    (`client.py:899`), which also covers the nested-route case for Postgres.
  - **Autocommit on another client.** A statement on another client outside any
    transaction autocommits beside the root. The fix: both of the client's
    out-of-transaction connection paths clear the record before they check out a pooled
    connection.
    - `_statement_conn` serves every single-statement method in autocommit
      (`client.py:631`).
    - `__acquire_conn` serves `fetch_all_batched`, which wraps an out-of-transaction scan
      in a short-lived transaction of its own and commits it, and `health`
      (`client.py:589`).

    A query that also runs such a read loses only the skip.
  - **Shared record.** The record is one per task and shared by every client, so a bypass
    on any client, in a nested scope or a child task, clears the root's own claim.

  Pinned by:
  - a mock test that ties each mock's answer to whether a write in its read-only root is
    actually refused, at the root and nested in an outer transaction;
  - Postgres unit tests, with a fake client, for a root `BEGIN`, a savepoint, a read-write
    root, a `detached()` scope (at the root and from a nested scope), and an autocommit
    statement on a second client;
  - Postgres integration tests: a savepoint root lets a write land, and a `detached()`
    insert, a second client's transaction, or its autocommit insert clears the claim;
  - a core test where a nested scope on another route commits an independent transaction,
    and a cancel in the read-only root's commit window reports `commit_ambiguous`;
  - core and CLI tests that assert the reported code (`deadline_exceeded`, `interrupted`,
    `commit_ambiguous`) on the deadline path and under a signal.

  Removing the skip fails eight of those tests. Removing only the route check fails the
  nested-route test.

  Still outside the claim, as for any transaction:
  - a write to another store (Redis, a queue, a blob);
  - `dblink` or `postgres_fdw`.

  Neither ever joined the transaction the commit mark covers.
- **Proposed row (RFC 0077):** `ASSUMED` — a read-only root marks no commit point only
  when three things hold:
  - its manager implements `ReadOnlyAware` and answers exactly `True` for the transaction
    it actually opened;
  - no nested scope on another route finished its body;
  - no after-commit callback is queued;
  - for Postgres, no `detached()` statement, autocommit statement, `bound_connection()` or
    other write-capable root ran beside it.

  Every other root marks one. A manager may answer `True` only if its own store refuses
  every write to that transaction on every path. Follow-up, not built: make the Mongo,
  Firestore and Neo4j write adapters refuse writes inside a read-only root, as the mocks
  do, so they can implement the protocol too.

## Review findings — 2026-10-28

PR #693. Three findings from CodeRabbit and CodeAnt, all fixed, plus the Codecov patch check,
then four more from CodeRabbit's second pass (R-5 to R-8), all fixed. R-1 and R-3 add
conditions to D-097's summary and proposed row, both amended in place.

| # | Severity | Finding | Status |
|---|---|---|---|
| R-1 | Medium | A read-only root skipped the mark while an after-commit callback was queued. The callback runs after the root exits and may write, so a cancel in the drain came back retryable after that write (CodeRabbit, CodeAnt) | Fixed — a queued callback keeps the mark |
| R-2 | Medium | `bound_connection()` on another client never cleared the read-only record, though the pool commits the connection's statements when it goes back (CodeRabbit) | Fixed — it clears the record before checking out the connection |
| R-3 | Low | A nested scope on another route was recorded on entry, so one whose body failed and rolled back still cost the root its skip when the root's body caught the error (CodeAnt) | Fixed — the route is recorded once the nested body succeeds, before its commit, so a torn commit still counts |
| R-4 | — | Patch coverage: the record's fallback for a generator finalized in another context, and a `None` branch for the route set that a nested scope never takes (Codecov) | A unit test covers the fallback; the branch is gone, since the root sets the route set with the depth |
| R-5 | Medium | A read-only root opened directly on a second Postgres manager, inside the first, replaced the first's record. A `detached()` write inside it cleared only the inner record, so the outer root still answered `True` (CodeRabbit) | Fixed — the record holds one box per open root, and a bypass clears all of them |
| R-6 | Low | Before `configure_logging`, the fallback renderer did not merge the bound context, so the `commit_ambiguous` warning, and every other, lost the invocation's ids (CodeRabbit) | Fixed — the fallback chain merges it after the level filter, as the configured chain does |
| R-7 | Low | A logger that raised skipped the span event too (CodeRabbit, unverified) | Fixed — the two records are attempted separately |
| R-8 | Low | D-095's heading named only the CLI as converting, though the saga executors convert too; D-097's summary listed three conditions where the row has four (CodeRabbit) | Fixed in place |

Each fix was checked against its own removal.

## Decision-row outcomes — 2026-11-04 (RFC 0077)

The maintainer accepted D-095 at `LOCKED` and D-097 at `ASSUMED`, as proposed, now RFC 0077
§11 rows 29 and 30. D-096 proposed no row; D-095's row covers it.

| RFC | Row | Outcome | Grade | Decision | From |
|---|---|---|---|---|---|
| 0077 | 29 | Accepted | `LOCKED` | Only a boundary that owns its process and result channel (the CLI) or its journal (the saga executors) converts a cancel after the commit point; every other one records it and re-raises | D-095 |
| 0077 | 30 | Accepted | `ASSUMED` | A read-only root marks no commit point only when its manager answers `ReadOnlyAware` exactly `True` for the transaction it opened and nothing write-capable ran beside it | D-097 |

---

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

# Unit 13 · RFC 0068 P1 — cross-process grants cache invalidation

Branch `feat/grants-invalidation-broadcast`. RFC 0068 P1 per §12: the in-memory push port in
`forze_mock`, `GrantsInvalidation`, the lifecycle step, after-commit publishing,
`invalidate_grants`, the simulation and Redis tests, and the docs. The decision table is the
design this unit is measured against. Rows 7 and 8 were `OPEN` and are decided here (D-105,
D-106). Every `LOCKED` and `ASSUMED` row held as written, but row 5 needed two additive
fields on the cache push contract the RFC's scope says it would not touch (D-112, D-113).

**Drift count: 0.** Ten entries, D-105 to D-114: four `discovery`, six `spec-gap`.

**Where each item lives.** The broadcast (markers, `GrantsInvalidation.subscribe` and
`publish`, `invalidate_after_commit`) is in
[`grants_cache.py`](../src/forze_identity/authz/services/grants_cache.py). The resolver's
`forget` and the cache bypass are in
[`grants.py`](../src/forze_identity/authz/services/grants.py). The step and the app-facing
`invalidate_grants` are in
[`execution/grants_invalidation.py`](../src/forze_identity/authz/execution/grants_invalidation.py),
the metrics exporter in [`observability.py`](../src/forze_identity/authz/observability.py).
The contract's `live_within` and `ended` are in
[`invalidation.py`](../src/forze/application/contracts/cache/invalidation.py), and the Redis
hub's side of them in
[`kernel/client/invalidation.py`](../src/forze_redis/kernel/client/invalidation.py).
The mock push is `MockInvalidationPush` in [`state.py`](../src/forze_mock/state.py), used by
[`adapters/cache.py`](../src/forze_mock/adapters/cache.py). Tests:
`tests/unit/test_forze_authz/test_grants_invalidation.py` (unit and two-process scenarios),
`test_grants_invalidation_dst.py` (a two-node `Cluster`), `test_grants_cache_dst.py` (the
single-process simulation, now also with the broadcast on),
`tests/unit/test_forze_mock/test_cache_invalidation_push.py`,
`tests/unit/test_forze_redis/test_invalidation_hub.py` and
`tests/integration/test_forze_redis/test_redis_grants_invalidation.py`.

## D-105 — App code reaches `invalidate_grants` as a function over the kernel it registered

- **Touches:** RFC 0068 §5.4 and decision row 7. `OPEN` — "a resolver method via the kernel,
  or a dedicated port. Decide by what the kernel already exposes for `forget`".
- **RFC said:** the resolver gains `invalidate_grants(principal_id=None)`, "reachable from app
  code the same way `forget` is today".
- **Found:** app code reaches `forget` today only through the `GrantsCache` object it built
  and passed to `AuthzKernelConfig`. The resolver is built per port by a private factory over
  nine document query ports, so app code holds none. A dedicated port means a dependency key
  and a contract in `forze.application.contracts.authz` that every authz backend, the mock
  included, would implement for an identity-plane feature; the RFC's scope says no new port.
- **Because:** the object app code already holds is the kernel, the value it passes to
  `AuthzDepsModule(kernel=...)`, and the kernel carries both the cache and the broadcast.
- **Class:** `discovery`.
- **Consequence:** `invalidate_grants(ctx, kernel, principal_id=None)` is exported from
  `forze_identity.authz`. The resolver keeps its method's name, `forget`, which the services
  package exports: it now takes `principal_id: UUID | None` with no default, so flushing
  everyone takes an explicit `None`, and it broadcasts; role assignment, its only caller, is
  unchanged. Both run one function,
  `invalidate_after_commit`: the local forget or clear, then the publish, deferred to the
  commit. `GrantsCache.forget` and `clear` stay synchronous and local.
- **Proposed row (RFC 0068):** `ASSUMED` — app code calls `invalidate_grants(ctx, kernel,
  principal_id=None)` with the kernel it registered. There is no port and no dependency key;
  the resolver's own `forget` serves role assignment.

## D-106 — The marker's value is its version token and nothing else

- **Touches:** RFC 0068 §5.3 and decision row 8. `OPEN` — "nothing, an origin id, a
  timestamp. Correctness does not depend on it; decide and log".
- **Found:** the push contract delivers `CacheInvalidation(key, tenant)` and no value, and
  Redis `CLIENT TRACKING` BCAST sends key names only. Only a reader of the key sees a value,
  and no subscriber reads it. An origin id could skip self-echo only by reading the key on
  every event, which costs more than the idempotent forget row 10 accepts. A timestamp would
  serve only an operator reading the key within `marker_ttl`.
- **Because:** nothing put in the value can reach the receiving side of a broadcast.
- **Class:** `discovery`.
- **Consequence:** the marker is written as `set_versioned(marker, token, token,
  ttl=marker_ttl)`. The token is a fresh `uuid4().hex` from the entropy source, so it is
  deterministic under simulation.
- **Proposed row (RFC 0068):** `ASSUMED` — the marker value is its version token; anything a
  subscriber could act on has to travel in the key.

## D-107 — A broadcast with no live subscription makes decisions read the bindings

- **Touches:** RFC 0068 §5.2 and decision row 5. The row covers a step that cannot subscribe,
  not a step that never runs.
- **RFC said:** "Configuring a broadcast that cannot run … fails at startup. A silent
  fall-back to TTL-only would leave the app believing revocation is prompt."
- **Found:** no deps module can add a lifecycle step, and the kernel cannot see whether one
  is registered. A process configured with the broadcast and no step receives nothing. That
  covers a forgotten registration, a job reusing the kernel without a lifecycle, and a
  decision before startup or after shutdown. Each would serve cached grants for the TTL after
  a revocation elsewhere, and no startup hook runs to refuse it.
- **Because:** the configuration is the same in a process that runs the step and in one that
  does not, so only the running process can tell.
- **Class:** `spec-gap` — knowable from the lifecycle contract before any code.
- **Consequence:** `GrantsInvalidation.listening` says whether a live subscription in this
  process keeps a given cache current. The resolver serves from the cache only then, and
  reads the bindings otherwise. Reading rather than raising keeps every decision correct and
  available, at the cost of the cache's saving. It logs nothing: the docs say so, and a
  warning issued once would need mutable state on a frozen configuration.
- **Proposed row (RFC 0068):** `ASSUMED` — while a configured broadcast has no live
  subscription in the process, decisions read the bindings instead of the cache. A missing
  step costs the cache's speed, never the revocation's reach.

## D-108 — The step requires a long-running process

- **Touches:** RFC 0068 §5.2. Unlisted: the RFC does not say where the subscription can run.
- **Found:** the Redis subscription is a listener task on one pinned connection. While a
  serverless function is frozen, the network path can drop that connection silently. After
  the thaw the hub notices only once a keepalive `PING` goes unanswered: one goes out every
  15 s and counts as failed after 5 s (D-114), so up to about 20 s later. Until then the
  process trusts a stream that may have a gap and has sent no flush.
- **Because:** decision 3 rests on a gap being signalled, and a frozen listener cannot signal
  one in time.
- **Class:** `spec-gap`.
- **Consequence:** the step is marked `requires_long_running=True`. A `SERVERLESS` runtime
  refuses to assemble with it, and such a deployment stays TTL-only, knowingly.
- **Proposed row (RFC 0068):** `ASSUMED` — the subscription needs a process that keeps
  running; a serverless runtime refuses the step rather than trust a listener it freezes.

## D-109 — The mock push is opt-in per route, synchronous, and has no expiry

- **Touches:** RFC 0068 §6 ("a `forze_mock` cache port implementing
  `SupportsInvalidationPush` … with a way to drop events and to trigger a reset"). The
  fidelity choices are unlisted.
- **Found:** three choices the RFC does not make.
  - The document L1 subscribes whenever its cache port can push. On by default, the mock push
    would change L1 behaviour in every existing mock test. It is opt-in per route,
    `MockRouteConfig(invalidation_push=True)`, as `RedisCacheConfig` has it.
  - Delivery is synchronous, inside the write, so the window between commit and arrival is
    zero in the simulation.
  - The mock has no clock-based expiry, so nothing broadcasts on expiry and §9's second
    flush is not modelled. Nor would a superseded body ever go, and every marker is a new
    version, so a versioned write drops the body its pointer left, which nothing else
    reaches.

  The subscribers sit on `MockState` as machinery, beside the lock: snapshots leave them out
  (`_LIVE_FIELDS`), and `clear()` and restoring a snapshot keep them and flush them, as
  `FLUSHALL` does. Disposing
  a routed tenant state ends them with `ended` set, as a closing client does (D-113). As with
  Redis, only versioned writes and the
  delete of a versioned entry broadcast, and only a tenant-aware subscriber hears a
  tenant-aware writer.
- **Because:** each is the smallest model that still exercises rows 2, 3, 9 and 10, with
  `dropping` and `reset()` standing in for a broken stream and its reconnect.
- **Class:** `spec-gap`.
- **Consequence:** the simulation proves ordering and flushing, not latency. The window and
  the second flush are documented; the window is exercised against Redis only.
- **Proposed row (RFC 0068):** `ASSUMED` — the mock push is opt-in per route, delivers inside
  the write and models no expiry; latency and the expiry flush are outside the simulation.

## D-110 — The two-process simulation records its own operation events

- **Touches:** RFC 0068 §6 ("`no_permission_after_deactivation` runs with the broadcast on").
- **Found:** `forze_dst.Cluster` runs node workloads, not registered operations. It projects
  no `operation` events and drives no lifecycle plan, and its virtual-time stamps can tie, so
  they cannot order a revoke against a write.
- **Because:** the invariant reads `op`, `outcome`, `start_seq` and `end_seq`, and nothing in
  a cluster run produces them.
- **Class:** `discovery`.
- **Consequence:** each node records its calls as `operation` events, numbered from one
  counter the run shares, and runs the step's startup and shutdown itself. The
  single-process invariant then judges the cluster unchanged. A `node_error` guard stops a
  node that failed from passing vacuously, and a run with the broadcast dropped must fire.
  The single-process `Simulation` runs the step through its lifecycle plan (`runtime=True`).
- **Proposed row (RFC 0068):** none. A test-harness fact, not a design decision.

## D-111 — A tenant-aware marker route fails every untenanted publish

- **Touches:** RFC 0068 §5.1 (`cache` "with a static namespace") and decision row 4.
- **Found:** a tenant-aware cache port refuses a write with no tenant bound. A marker
  published outside a tenant fails, and is only logged and counted (row 6). A tenant-aware
  Redis subscriber still hears every tenant's markers, so inside a tenant the broadcast works
  and the failure is intermittent. A principal is forgotten in every tenant anyway, so the
  marker gains nothing from a tenant.
- **Because:** tenancy is a property of the route, which the RFC's "static namespace" does
  not cover.
- **Class:** `discovery`.
- **Consequence:** startup refuses a tenant-aware marker route
  (`authz_grants_invalidation_tenant_aware`). The cache contract does not report
  tenant-awareness, so the step reads `tenant_aware` off the backend behind the port, which
  every tenancy-capable adapter carries through `TenancyMixin`. The docs say so.
- **Proposed row (RFC 0068):** `ASSUMED` — startup refuses a tenant-aware marker route; a
  marker names a principal, and the forget it causes spans tenants.

## D-112 — A returned subscription is not a live stream

- **Touches:** RFC 0068 §5.2, decision row 5, and the scope's "no new port, no new contract".
- **RFC said:** startup fails when "the call returns `None`"; §3 reads the contract as
  returning `None` "when push is unavailable".
- **Found:** Redis's `track_invalidations` returns the unsubscribe before `CLIENT TRACKING`
  is set up. A RESP2 connection or a refused `CLIENT TRACKING` only fails in the hub's own
  task, which logs, flushes and retries. Startup passed, the cache counted as current, and
  no push ever arrived.
- **Because:** the hub was built for the document L1, which may start TTL-only and pick push
  up later; a broadcast that row 5 must refuse cannot.
- **Class:** `spec-gap` — the hub's behaviour was readable before the design.
- **Consequence:** `SupportsInvalidationPush.subscribe_invalidations` gains a keyword,
  `live_within: timedelta | None = None`. With it, the port returns only once the stream is
  live, and `None` when it fails or takes longer, detaching the attempt. The Redis hub
  settles each waiting subscriber when a setup that includes its prefixes succeeds, or is
  refused for good (a RESP2 connection, a refused `CLIENT TRACKING`, a server error), so a
  refusal answers at once. A dropped or slow connection leaves the waiter waiting while the
  hub retries, so one that recovers within the bound still starts. A wait that times out,
  is cancelled or is ended by `stop()`
  detaches; one that times out at the moment the stream came up counts as live. Because a
  waiter can now leave while the connection is being checked out, the hub arms no tracking
  when no subscriber is left: `BCAST` with no prefix would track every key. The grants step
  waits up to ten seconds. The L1 passes no bound and behaves as before; the mock is live at
  once.
- **Proposed row (RFC 0068):** `ASSUMED` — startup waits, up to ten seconds, for the push
  stream to be live, through an additive keyword on the push contract; a port that answers
  "subscribed" but never connects fails startup like one that declines.

## D-113 — A stream that stops has to say so

- **Touches:** RFC 0068 §5.2 and decision rows 3 and 5.
- **Found:** `RedisClient.close()` stopped the hub and dropped its subscribers without a
  word. The grants cache kept counting as current and kept caching, with nothing left to
  invalidate it.
- **Because:** the contract had flushes for gaps and nothing for an end.
- **Class:** `spec-gap`.
- **Consequence:** `CacheInvalidation` gains `ended: bool = False`. Stopping the hub tells
  each subscriber, through a new `on_end` callback or, without one, its reset, and the Redis
  adapter sends a last flush with `ended` set. The grants subscription clears the cache and
  detaches, so decisions read the bindings again. The L1 treats it as the flush it is, and
  does not subscribe again; a client closes at process shutdown. A stream that ends after
  coming up but before the grants subscription attaches fails startup, as an unavailable one
  does. The mock ends its subscriptions when a routed tenant state is disposed.
- **Proposed row (RFC 0068):** `ASSUMED` — the end of a push stream is an event; a subscriber
  that relies on push stops trusting its cache on it.

## D-114 — A half-open tracking connection reads as quiet

- **Touches:** RFC 0068 decision row 3 and §9 ("the tracking hub reports a reset on
  reconnect").
- **Found:** the hub sent a keepalive `PING` every 15 s and never checked for its reply. On
  a half-open TCP connection every read times out as a quiet stream does, so no error, no
  reset and no reconnect came until the operating system gave up on the socket.
- **Because:** a gap the transport cannot see has to be inferred from a reply that does not
  come.
- **Class:** `spec-gap`.
- **Consequence:** a `PING` left unanswered for five seconds is a stream failure: every
  subscriber flushes and the hub reconnects with backoff, as on any other failure. The
  backoff resets only once a connection has answered a `PING`, not when it sets up, so a
  server that stalls past five seconds, or accepts tracking and then drops, is retried less
  and less often rather than every 20 s.
- **Proposed row (RFC 0068):** `ASSUMED` — a keepalive `PING` unanswered within five seconds
  is a gap in the stream, and row 3's flush applies.

## Review findings — 2026-11-02

Review of the unit's first commit, before it was published.

| # | Severity | Finding | Status |
|---|---|---|---|
| R-1 | Bug | A RESP2 client or a refused `CLIENT TRACKING` passed startup: the subscription returned before tracking was set up (row 5) | Fixed (D-112): startup waits for the live stream; a Redis test pins the RESP2 refusal |
| R-2 | Risk | The keepalive `PONG` was never checked, so a half-open connection stayed "live" | Fixed (D-114) |
| R-3 | Risk | Closing the Redis client dropped subscribers silently; the cache stayed in use | Fixed (D-113) |
| R-4 | Risk | A re-attached cache could serve an entry from before the gap until the transport's first flush arrived | Fixed: `subscribe` clears the cache before it counts as current |
| R-5 | Risk | A tenant-aware marker route was only warned against | Fixed (D-111): startup refuses it |
| R-6 | API | The resolver's `forget` was renamed, removing an exported method | Fixed (D-105): `forget` keeps its name, with the widened signature |
| R-7 | Test | Decision 9 was not tested through the broadcast | Fixed: a read in flight when a broadcast lands is not stored |
| R-8 | Docs | The changelog entry was over 320 characters | Fixed |

## Review findings — 2026-11-02 (second round)

| # | Severity | Finding | Status |
|---|---|---|---|
| R-9 | Bug | A setup reached with no subscriber left armed `CLIENT TRACKING ON BCAST` with no prefix, tracking every key | Fixed (D-112): no tracking without a prefix; a hub test pins it |
| R-10 | Bug | A waiter cancelled during the live wait stayed subscribed, its callback firing into an orphaned cache | Fixed (D-112): any exit but success detaches, then cancellation propagates |
| R-11 | Risk | A wait timing out just as the stream came up failed startup | Fixed (D-112): the settled outcome is read after a timeout |
| R-12 | Risk | Backoff reset on every setup, so a stalling server cycled flush-and-reconnect about every 20 s | Fixed (D-114): it resets on the first answered `PING` |
| R-13 | Fidelity | The mock never ended a subscription | Fixed (D-109, D-113): disposing a routed tenant state ends them; `clear()` flushes them |
| R-14 | Test | The L1 tests' push stubs lacked `live_within` | Fixed |
| R-15 | Test | The hub's fake connection never interleaved a push frame with the `PONG`; hanging, cancelled and stopped waits were untested | Fixed: hub tests for each, and for backoff growth |
| R-16 | Test | Whether the re-attach test needs the clear in `subscribe` | Confirmed by mutation: without it the test fails |

## Review findings — 2026-11-02 (PR #815)

| # | Severity | Finding | Status |
|---|---|---|---|
| R-17 | API | A bare `forget()` on the resolver flushed and broadcast catalog-wide | Fixed: `principal_id` has no default; `None` is passed to flush everyone. `invalidate_grants` keeps the RFC's default |
| R-18 | Bug | A transient setup failure answered a `live_within` waiter as unavailable at once, though a retry could recover within the bound | Fixed (D-112): only a refusal answers at once; hub tests pin both paths |
| R-19 | Bug | A stream that ended after coming up but before the subscription attached left the cache counted as current on a dead stream | Fixed (D-113): startup fails as for an unavailable stream; tested |
| R-20 | Fidelity | Restoring a mock snapshot left push subscribers holding values from the previous state | Fixed (D-109): the restore flushes them; tested |
| R-21 | Bug | The mock's push raised for an empty batch on a tenant-aware port with no tenant; Redis returns early | Fixed: an empty batch returns first; its docstring names the `tenant_aware` split |
| R-22 | Docs | The client port's docstring left out the `on_end` fallback and the other `None` cases | Fixed |
| R-23 | Docs | The changelog left out the TTL fallback and the app's `invalidate_grants` duty, and the Fixed entry carried transport mechanics | Fixed |
| R-24 | Docs | The index row and the status line said "this PR" | Fixed: #815 |
| R-25 | Docs | D-108 put detection at 15 s, which D-114 and the code contradict | Fixed: up to about 20 s, a `PING` every 15 s failing after 5 s |
| R-26 | Fidelity | The mock ignores `ttl`, so each marker publish left an unreachable body and a long-running mock grew without bound | Fixed (D-109): a versioned write drops the body its pointer left; 100 publishes leave one body per marker key |

## Decision-row outcomes — 2026-11-03 (RFC 0068)

The author accepted D-107 and D-108 as proposed, and D-107 with one addition: each bypass is
counted. D-107 gives a frozen configuration as the reason a forgotten step warns nobody, but
`GrantsInvalidation` already keeps mutable counters. A follow-up exports
`forze.authz.grants_invalidation.bypasses`, so a missing step shows as a metric rather than as
load on the bindings. It still logs nothing. The other
proposed rows in this unit await the author.

| RFC | Row | Outcome | Grade | Decision | From |
|---|---|---|---|---|---|
| 0068 | 11 | Accepted, **with a counter** | `ASSUMED` | While a configured broadcast has no live subscription in the process, decisions read the bindings instead of the cache, and each one outside a transaction is counted. A missing step costs the cache's speed, never the revocation's reach | D-107 |
| 0068 | 12 | Accepted | `ASSUMED` | The subscription needs a process that keeps running; a serverless runtime refuses the step rather than trust a listener it freezes | D-108 |

## Decision-row outcomes — 2026-11-04 (RFC 0068)

The maintainer accepted the remaining proposed rows in this unit as proposed. D-105 and D-106
settle the `OPEN` rows 7 and 8; D-109 and D-111 to D-114 are appended as rows 13 to 17. D-110
proposed no row.

| RFC | Row | Outcome | Grade | Decision | From |
|---|---|---|---|---|---|
| 0068 | 7 | Accepted, settles the row | `ASSUMED` | App code calls `invalidate_grants(ctx, kernel, principal_id=None)` with the kernel it registered; no port, no dependency key | D-105 |
| 0068 | 8 | Accepted, settles the row | `ASSUMED` | The marker value is its version token; anything a subscriber could act on travels in the key | D-106 |
| 0068 | 13 | Accepted | `ASSUMED` | The mock push is opt-in per route, delivers inside the write and models no expiry | D-109 |
| 0068 | 14 | Accepted | `ASSUMED` | Startup refuses a tenant-aware marker route | D-111 |
| 0068 | 15 | Accepted | `ASSUMED` | Startup waits up to ten seconds for the push stream to be live, through an additive keyword on the push contract | D-112 |
| 0068 | 16 | Accepted | `ASSUMED` | The end of a push stream is an event; a subscriber that relies on push stops trusting its cache on it | D-113 |
| 0068 | 17 | Accepted | `ASSUMED` | A keepalive `PING` unanswered within five seconds is a gap in the stream, and row 3's flush applies | D-114 |

---

# Unit 14 · RFC 0009 P1 — OIDC completeness

Branch `feat/oidc-completeness`. RFC 0009 §5 in full: §5.1 discovery
(`oidc/discovery.py`, `OidcIdpPreset.from_issuer`), §5.2 the RFC 7662 introspection verifier
(`oidc/introspection.py`), §5.3 the Kratos whoami verifier (`oidc/whoami.py`), §5.4 claim-mapper
growth and extractors (`oidc/claims.py`), plus the shared verdict cache (`oidc/_cache.py`). The
§11 P1 tests: the verifier battery, the claims tables, the wiring guard, and a Keycloak 26.8.1
testcontainer for discovery → JWKS → claims and introspection, Basic and `private_key_jwt`. No
P2–P4 work: no assertion slot, no `AuthnResult.assertion`, no claims-backed grants. Zero
framework change, as §5's heading says. The RFC was written on 2026-08-08; this unit is measured
against it and against the code as it stood at `579059c63`.

**Drift count: 3.** Fourteen entries, D-150 to D-163: three `drift` (D-150, D-153, D-159),
nine `spec-gap`, two `discovery`. No §10 decision was contradicted. Decision #2 (`_forze.*`
normalization at the mapper), #4 (discovery is construction-time only) and #9 (bounded, short
caches clamped by `exp`, digest keys) are built as written; D-154 and D-158 tighten #9 and #2
without departing from them.

**Where each item lives.** Discovery: `fetch_oidc_configuration`, `require_https`,
`OidcIdpPreset.from_issuer`. Introspection: `IntrospectionTokenVerifier._accept` holds every
acceptance rule. Whoami: `WhoamiSessionVerifier._accept`. Cache: `TokenCache`. Tests:
`tests/unit/test_forze_oidc/test_oidc_{discovery,introspection,whoami,claims_extraction,
verifier_battery,wiring_guard}.py` and
`tests/integration/test_forze_authn/test_oidc_keycloak.py`, over the new
`tests/support/keycloak.py`, which now owns the Keycloak image pin `tests/support/lakekeeper.py`
also uses. `httpx` was already in the `oidc` extra, as §5 says; `pyproject.toml` and `uv.lock`
are unchanged. No Zitadel container was run: §11 names Zitadel and Keycloak, and only Keycloak
has a fixture today.

## D-150 — Client credentials are inline `str | SecretStr`, not `SecretRef`

- **Touches:** §5.2, last sentence. No §10 row.
- **RFC said:** "Client credentials resolve via the secrets plane (`SecretRef`), not inline
  strings, matching [[identity-hardening-plan-2026-07]] posture."
- **Found:** nothing in `forze_identity` resolves a secret through the secrets plane. The
  Telegram preset takes `client_secret: str | SecretStr` (`telegram/config.py:31`), the VK
  preset an optional `str | SecretStr | None` (`builtin/idp/vk/config.py:34`), and
  `AuthnKernelConfig` takes raw `bytes`. A `SecretRef` needs a
  `SecretsPort`, which comes from `ctx.deps`. `TokenVerifierPort.verify_token` receives no
  context, and the factory that does is synchronous and builds the verifier once, so a ref
  would need a context-bound resolution seam that does not exist yet. `forze_kits`'
  `OAuth2TokenClient` resolves its refs per call through `ctx` for exactly this reason.
- **Because:** the RFC's premise — a posture to match — is not in the code. Matching what is
  there means inline `SecretStr`.
- **Class:** `drift`. The RFC covered it, and it was built otherwise.
- **Consequence:** `BasicClientAuth.client_secret` and `PrivateKeyJwtAuth.private_key` are
  `str | SecretStr`, `repr=False`, and are never logged or echoed in an error. A private key is
  probed at construction by signing once, and the probe's error is not chained, so key material
  cannot reach a traceback. Rotating a secret needs a restart.
- **Proposed row (RFC 0009):** `ASSUMED` — introspection client credentials are inline
  `str | SecretStr`, like the other identity presets. `SecretRef` support is a follow-up that
  needs a context-bound secrets seam on the verifier factory. It is additive: the field's type
  widens to `str | SecretStr | SecretRef`.

## D-151 — The introspection issuer is required, and an active verdict is still checked

- **Touches:** §5.2 (`expected_issuer: str | None = None`).
- **RFC said:** `expected_issuer` cross-checks `iss` "when present".
- **Found:** RFC 7662 §2.2 makes `iss` and `sub` optional in the response.
  `VerifiedAssertion.issuer` is required, and `MappingTableResolver` keys on
  `(issuer, subject)`. With no configured issuer and no `iss` in the response, no assertion can
  be built, and that misconfiguration would surface on the first request instead of at wiring.
- **Because:** the design took the claims map to be a full token claim set.
- **Class:** `spec-gap`.
- **Consequence:** `IntrospectionConfig.issuer: str` is required. A response without `iss`
  gets it; one with a different `iss` is refused. An active verdict is also refused when it
  lacks a non-empty `sub`, when its `exp` or `nbf` is outside the leeway, or when its `exp`,
  `nbf` or `iat` is not a finite number. JSON parsing admits `NaN` and `Infinity`, and `NaN`
  compares false both ways, so a bound check alone would admit it. `active: true` alone does
  not admit a token. The shared `OidcClaimMapper` refuses a numeric `exp` or `iat` it cannot
  turn into a datetime (`NaN`, `1e20`), or a JSON boolean, as `invalid_oidc_token` too. It
  used to raise a raw `ValueError`, which the JWKS verifier let escape for a signed `exp` of
  `1e20`. A mapper's own `ValueError` (an empty `iss` or `sub`, or a missing claim a custom
  `subject_claim` names) is now `invalid_oidc_token` in both the introspection and the JWKS
  verifier; the JWKS one let a signed empty `sub` escape the same way. The introspection and
  whoami configs refuse a `claim_mapper` whose `issuer_claim` is not `iss`, so their assertion's
  issuer is always the configured one; the JWKS verifier is unchanged and still records
  whatever claim its mapper names.
- **Proposed row (RFC 0009):** `ASSUMED` — introspection requires the issuer. It is recorded on
  every assertion, and a different `iss` in the response is refused.

## D-152 — Audience is required unless explicitly waived

- **Touches:** §5.2 (`audience: str | Sequence[str] | None = None`).
- **RFC said:** the audience is optional and defaults to `None`.
- **Found:** with no audience, any active token the issuer minted is accepted, for whichever
  client it was minted. `OidcTokenVerifier` refuses to construct without one by default
  (`enforce_issuer_and_audience=True`). Some issuers mint audience-less tokens: a Hydra client
  that requests no audience gets one.
- **Because:** the RFC did not apply the JWKS verifier's default to introspection.
- **Class:** `spec-gap`.
- **Consequence:** `require_audience: bool = True`. Construction refuses `audience=None` unless
  it is turned off, and the field's docstring names what turning it off accepts. An empty
  audience sequence, or one with a blank member, is refused at construction. A response whose
  `aud` list holds a non-string member is a rejected token, not read around.
- **Proposed row (RFC 0009):** `ASSUMED` — introspection requires an audience by default;
  `require_audience=False` is the explicit waiver.

## D-153 — Which failures are authentication and which are infrastructure, and their codes

- **Touches:** §5.2 ("`active: false` … → `exc.authentication(code="token_invalid")`") and
  §11 ("introspection 5xx (fail-closed)").
- **RFC said:** a rejected token is `token_invalid`. A 5xx fails closed, kind unstated.
- **Found:** RFC 7662 answers an unknown, revoked or expired token with 200 and
  `active: false`. A non-2xx is about the introspecting client (401: bad client credentials) or
  the issuer, never the token. The Keycloak test pins this: a wrong client secret is refused
  with `details == {"status": 401}`. The
  JWKS verifier already rejects with `invalid_oidc_token`. The VK verifier, the precedent for
  remote verification here, makes transport failures `infrastructure`.
- **Because:** reporting an outage or our own misconfiguration as "your token is invalid" sends
  clients to re-authenticate against an IdP that is down. Two codes for one meaning makes every
  client handle both.
- **Class:** `drift` for the code: the RFC named one and another was used. The taxonomy itself
  is a `spec-gap`.
- **Consequence:** rejected tokens are `authentication` with one code, `invalid_oidc_token`:
  inactive, `error` in a 2xx body, foreign `iss` or `aud`, missing `sub`, expired, not yet
  valid, and a JSON object with a malformed field (a non-finite time claim, a non-string `aud`
  member, a claim the mapper requires). Revoked and expired cannot be told apart. Transport
  errors, timeouts, non-2xx, and bodies that are not JSON or not a JSON object are
  `infrastructure` (`oidc_introspection_unavailable`, `oidc_introspection_invalid_response`).
  Both fail closed: no path emits an assertion without an active verdict. Whoami follows the
  same split. Kratos' 401 and 403 are about the session, so they are `authentication`
  (`invalid_session_token`); a session whose `expires_at` or `issued_at` is missing or
  malformed is `infrastructure` (`session_whoami_invalid_response`), as Kratos always sends
  `expires_at`.
- **Proposed row (RFC 0009):** `ASSUMED` — a rejected external credential is `authentication`
  with one code per verifier family (`invalid_oidc_token`, `invalid_session_token`). Anything
  that says nothing about the credential is `infrastructure`. Both fail closed.

## D-154 — The verdict cache keeps positives only, caps the TTL at five minutes, counts from the call

- **Touches:** §5.2 (`cache_ttl`, `cache_max_entries`, TTL clamped to `min(cache_ttl, exp - now)`)
  and decision #9.
- **RFC said:** bounded, short, clamped by `exp`, digest keys. It is silent on negative
  verdicts, on a maximum TTL, and on when the TTL starts.
- **Found:** each silence is a place a cache can outlive a revocation. A TTL counted from when
  the entry is stored stretches by the call's latency. A configurable TTL with no ceiling turns
  "short" into a default rather than a property.
- **Class:** `spec-gap`.
- **Consequence:** `TokenCache` stores only active verdicts. The TTL is counted from when the
  remote call began, at most `MAX_CACHE_TTL` (five minutes, the JWKS cache default), and zero
  disables it. It is clamped to the expiry the verifier checked and to the assertion's
  `expires_at`, measured from when the call returned. That wall-clock expiry is stored with
  the entry and checked again on every hit, so a forward jump of the system clock cannot serve
  an expired credential past the monotonic deadline. `ttl` must be a `timedelta` and
  `max_entries` an integer, or construction is refused. Eviction is least-recently-used at
  `max_entries`. Keys are the SHA-256 digest of the token. Tests pin that a revoked token dies
  at the TTL and never later, that the clamp applies inside the TTL, and the clock jump.
- **Proposed row (RFC 0009):** `ASSUMED` — verdict caches store active verdicts only, count the
  TTL from the start of the call, and refuse a TTL above five minutes.

## D-155 — Casdoor's default JWT carries roles as objects

- **Touches:** §5.4 ("`ClaimsPath("realm_access.roles")` — dotted path to a string list
  (Keycloak realm roles, Casdoor `roles`)") and the §4 survey row.
- **RFC said:** Casdoor's `roles` claim is a string list a `ClaimsPath` reads directly.
- **Found:** in Casdoor's default `JWT` token format the claims embed the user object, where
  `Roles []*Role` serializes as role objects (`{"owner", "name", "displayName", …}`) and only
  `Groups` is `[]string` (`object/token_jwt.go`, `object/role.go`, read 2026-11-02).
  `ClaimsPath("roles")` on that shape yields nothing.
- **Because:** the survey recorded the claim's name, not its element type.
- **Class:** `spec-gap`.
- **Consequence:** `ClaimsPath` takes `item_key`. `ClaimsPath("roles", item_key="name")` reads
  Casdoor's role objects, and string items still count as themselves. The claims table pins
  both, and pins that the objects yield nothing without `item_key`.
- **Proposed row (RFC 0009):** `ASSUMED` — `ClaimsPath(..., item_key=)` reads lists of objects.
  The Casdoor preset (P4) uses `item_key="name"` for roles.

## D-156 — Paths: placeholders fill after the split; `email_claim` is a dotted path

- **Touches:** §5.4 (`ClaimsPath("resource_access.{client}.roles", client=...)`;
  `email_claim: str | None = None  # "email"`).
- **RFC said:** a parametrized path, and an email claim name. Neither says how dots in a
  parameter or in the email's location are read.
- **Found:** Keycloak client ids may contain dots (`my.app`), and namespaced claims are URLs
  (`https://app.example/roles`). Formatting the template before splitting it would cut either
  into several segments. Kratos puts the email at `traits.email`.
- **Class:** `spec-gap`.
- **Consequence:** `ClaimsPath` splits the template on dots, then fills each segment, so
  `ClaimsPath("{c}", c="https://app.example/roles")` reads a namespaced top-level claim. An
  unfilled or malformed placeholder (`{a[x]}`, `{a!z}`, `{a`) or an empty segment is refused at
  construction as a configuration error. `email_claim` uses the
  same splitter and is a dotted path, so `"traits.email"` works for a Kratos session. The
  existing `tenant_claim` is unchanged: a literal top-level name.
- **Proposed row (RFC 0009):** `ASSUMED` — claim paths fill `{name}` placeholders after
  splitting on dots, and `email_claim` is a dotted path.

## D-157 — `ZitadelProjectRoles` emits no tenant hint in P1

- **Touches:** §5.4 ("when `org_id` is set, keeps only roles granted by that org and can emit
  the org id as the tenant hint"), §8.3 and decision #8.
- **RFC said:** the extractor can emit the org id as the tenant hint, which "is what makes
  Zitadel's claim also a tenancy source".
- **Found:** with a fixed `org_id`, the hint would be a constant, the same for every token. A
  per-token org hint is claims-derived tenancy, which decision #8 makes an explicit,
  config-gated posture, built in §8.3 as `ClaimsTenantResolver` in P4. `ClaimsExtractor`
  returns names, and the mapper owns the hint.
- **Because:** §5.4's sentence and §8.3 describe one capability in two phases.
- **Class:** `spec-gap`.
- **Consequence:** the extractor filters roles by org and nothing more. The user's own org
  reaches the hint through the existing `tenant_claim="urn:zitadel:iam:user:resourceowner:id"`,
  a literal top-level claim, and it stays a hint that membership validates.
- **Proposed row (RFC 0009):** `ASSUMED` — org-derived tenant hints belong to
  `ClaimsTenantResolver` (§8.3, P4), not to the roles extractor.

## D-158 — The mapper always drops a `_forze` claim the issuer sent

- **Touches:** §5.4 and decision #2 ("one grant resolver serves every IdP" from `_forze.*`).
- **RFC said:** extracted values land under `_forze` in the claims. It is silent on a `_forze`
  key the token already carries.
- **Found:** before this unit the mapper copied every claim. Some IdPs let users edit claims
  they emit: Kratos traits, custom user attributes. A token carrying `_forze.roles` would then
  read as normalized roles to every W2 consumer, the moment P2 ships.
- **Class:** `spec-gap`.
- **Consequence:** `OidcClaimMapper` drops any incoming `_forze` key and writes its own only
  when it is configured to extract something. With nothing configured, `_forze` is absent. The
  changelog marks this a behaviour change: an issuer-sent `_forze` claim no longer reaches the
  snapshot.
- **Proposed row (RFC 0009):** `ASSUMED` — `_forze` in `VerifiedAssertion.claims` is written by
  the mapper alone. An issuer-supplied one is dropped.

## D-159 — The whoami verifier is Kratos-shaped, with no configurable identity path

- **Touches:** §5.3 ("`identity_path` defaults (`identity.id` → subject, configured issuer
  constant, `expires_at` from the session)"; "protocol-generic 'session endpoint' shaped").
- **RFC said:** a config with identity-path defaults, implying they can be overridden.
- **Found:** besides the subject path, every rule is Kratos': `active: true`,
  `identity.state == "active"`, an RFC 3339 `expires_at`, 401 for no session and 403 for an
  assurance level too low. A `subject_path` knob alone would not fit a second session endpoint.
  No second endpoint shape exists to design against.
- **Class:** `drift`. The RFC described a knob that was not built.
- **Consequence:** the subject is `identity.id`. `WhoamiConfig` carries `endpoint`, `issuer`,
  `credential_style` (required, with no default to guess), `cookie_name`
  (`ory_kratos_session`, which must be an RFC 6265 token), `traits_to_claims`, cache bounds,
  `timeout` and `claim_mapper`, which must read the issuer from `iss` and the subject from
  `sub`. The claims are `iss`, `sub`, `exp`, `iat`, `sid`, `traits` and `metadata` (from
  `metadata_public`), so 5.4 extraction works as for a token. The identity must carry
  `state: "active"`; a missing `state` is refused rather than read as active. A session must
  carry a valid `expires_at`. `issued_at` falls back to `authenticated_at` only when it is
  absent or null, and a malformed one is refused. A credential that
  is not printable ASCII free of cookie separators is refused before any request, so it cannot
  smuggle a cookie or a header. Like the VK verifier and the code-exchange helpers, both
  remote verifiers open an `httpx` client per call: nothing in `forze_identity` holds a
  lifecycle-closed client, and the verdict cache absorbs bursts.
- **Proposed row (RFC 0009):** `ASSUMED` — the whoami verifier is Kratos-shaped. A second
  session endpoint generalizes it when one exists.

## D-160 — Discovery requires https, reads no algorithms, follows no redirects

- **Touches:** §5.1. Decision #4 is honored.
- **RFC said:** fetch the document, check `issuer` equality, extract four endpoints. It is
  silent on scheme, algorithms and redirects.
- **Found:** a document over http, an http introspection endpoint in it, or an
  `id_token_signing_alg_values_supported` read into the allowlist would each let the network
  choose what the verifier trusts. `oauth/authorize.py` already allows plain http only on a
  loopback host (RFC 8252's carve-out). That is the repo's one development exemption, and it
  needs no flag.
- **Class:** `spec-gap`.
- **Consequence:** the issuer and every endpoint read from the document must be https, or http
  on a loopback host, parsed with `urlsplit`. The issuer may carry no query or fragment.
  A malformed port is a configuration error. Redirects are not followed. Every timeout here
  and on the remote verifiers must be a finite, positive number. The document's algorithms
  are ignored: `from_issuer` keeps the preset's default `("RS256",)` unless `algorithms` is
  passed. Transport failure is
  `infrastructure` (`oidc_discovery_unavailable`). Everything else is `configuration`
  (`oidc_issuer_mismatch`, `oidc_discovery_invalid`). `OidcIdpPreset` gains `metadata` and
  `claim_mapper`; a `claim_mapper` beside `tenant_claim` is refused rather than one silently
  winning. `from_issuer` also takes `timeout` and `transport`.
- **Proposed row (RFC 0009):** `ASSUMED` — discovery and remote-verifier endpoints are https,
  or http on loopback only. Algorithms are never read from the discovery document.

## D-161 — `private_key_jwt` takes an explicit audience and refuses HMAC algorithms

- **Touches:** §5.2 (`client_auth: BasicClientAuth | PrivateKeyJwtAuth`).
- **RFC said:** the two client-auth types, with no fields.
- **Found:** RFC 7523's `aud` "identifies the authorization server". Zitadel wants its issuer,
  and Keycloak accepts its issuer: the integration test authenticates with `aud` = issuer, a
  `kid` header and a client JWKS. An HMAC algorithm is `client_secret_jwt`, another method.
  RFC 6749 §2.3.1 form-urlencodes the Basic credentials before encoding them, and `httpx`'s
  `auth=` does not.
- **Class:** `spec-gap`.
- **Consequence:** `PrivateKeyJwtAuth(client_id, private_key, audience, key_id=None,
  algorithm="RS256")`. The audience is required, the algorithm must be asymmetric, and the
  assertion lives 60 seconds with a CSPRNG `jti`. `BasicClientAuth` form-urlencodes both parts.
- **Proposed row (RFC 0009):** `ASSUMED` — the `private_key_jwt` audience is explicit
  configuration, conventionally the issuer.

## D-162 — Keycloak answers `active: false` to a client outside the token's audience

- **Touches:** §11 (Keycloak end to end) and the docs.
- **Found:** Keycloak 26.8.1 answered `{"active": false}` with HTTP 200 when a
  correctly-authenticated client introspected a valid token whose `aud` did not include it.
  The same token was active for a client in its audience.
- **Because:** Keycloak's own introspection policy. It cannot be seen before a real server is
  run.
- **Class:** `discovery`.
- **Consequence:** the test realm puts each resource server in the token's audience, which is
  how a real deployment is shaped. The integration page says so, since otherwise the symptom is
  an unexplained `invalid_oidc_token`.
- **Proposed row (RFC 0009):** none. This is an engine fact, recorded for the Keycloak preset
  (P4).

## D-163 — The wiring guard already covered the new verifiers

- **Touches:** §11 ("the existing external-verifier + `JwtNativeUuidResolver` guard extends to
  the new verifiers").
- **Found:** the guard in `AuthnDepsModule.__call__`
  (`authn/execution/deps/module.py`, the `token_overrides_keys - resolver_overrides_keys` loop)
  refuses any `token_verifiers` override on a token route without a `resolvers` override,
  whatever the verifier's type.
- **Class:** `discovery`.
- **Consequence:** no guard code changed. `test_oidc_wiring_guard.py` pins that the JWKS,
  introspection and whoami factories are each refused without a resolver, resolve to their
  verifier with one, and wire through `oidc_bootstrap_identity_deps`.
- **Proposed row (RFC 0009):** none.

## Decision-row outcomes — 2026-11-03 (RFC 0009)

The author accepted D-150 and D-153 as proposed. Both are `drift` from §5.2, accepted as
departures from its letter: §5.2 stands as written, and §10 rows 12 and 13 override it. The
other proposed rows in this unit, D-159's among them, await the author.

| RFC | Row | Outcome | Grade | Decision | From |
|---|---|---|---|---|---|
| 0009 | 12 | Accepted | `ASSUMED` | Introspection client credentials are inline `SecretStr` or `str`, like the other identity presets. `SecretRef` support is a follow-up that needs a context-bound secrets seam on the verifier factory, and only widens the field's type | D-150 |
| 0009 | 13 | Accepted | `ASSUMED` | A rejected external credential is `authentication` with one code per verifier family (`invalid_oidc_token`, `invalid_session_token`). Anything that says nothing about the credential is `infrastructure`. Both fail closed | D-153 |

## Decision-row outcomes — 2026-11-04 (RFC 0009)

The maintainer accepted the remaining proposed rows in this unit as proposed, now RFC 0009 §10
rows 14 to 23. D-159 is `drift` from §5.3, accepted as a departure from its letter: §5.3 stands
as written, and row 21 overrides it. D-162 and D-163 proposed no row.

| RFC | Row | Outcome | Grade | Decision | From |
|---|---|---|---|---|---|
| 0009 | 14 | Accepted | `ASSUMED` | Introspection requires the issuer, records it on every assertion, and refuses a different `iss` | D-151 |
| 0009 | 15 | Accepted | `ASSUMED` | Introspection requires an audience by default; `require_audience=False` is the explicit waiver | D-152 |
| 0009 | 16 | Accepted | `ASSUMED` | Verdict caches keep active verdicts only, count the TTL from the call, and refuse a TTL above five minutes | D-154 |
| 0009 | 17 | Accepted | `ASSUMED` | `ClaimsPath(..., item_key=)` reads lists of objects; the Casdoor preset uses `item_key="name"` | D-155 |
| 0009 | 18 | Accepted | `ASSUMED` | Claim paths fill `{name}` placeholders after splitting on dots; `email_claim` is a dotted path | D-156 |
| 0009 | 19 | Accepted | `ASSUMED` | Org-derived tenant hints belong to `ClaimsTenantResolver` (P4), not to the roles extractor | D-157 |
| 0009 | 20 | Accepted | `ASSUMED` | `_forze` in `VerifiedAssertion.claims` is written by the mapper alone | D-158 |
| 0009 | 21 | Accepted, **as a departure** | `ASSUMED` | The whoami verifier is Kratos-shaped; a second session endpoint generalizes it | D-159 (drift) |
| 0009 | 22 | Accepted | `ASSUMED` | Discovery and remote-verifier endpoints are https, or http on loopback only; algorithms are never read from discovery | D-160 |
| 0009 | 23 | Accepted | `ASSUMED` | The `private_key_jwt` audience is explicit configuration, conventionally the issuer | D-161 |

---

# Unit 16 · RFC 0050 P0+P1 — child collection reconciliation

Branch `feat/child-collection-reconcile`. RFC 0050 §12 P0 then P1. P0 read the origin
application's three helpers in `app/src/erp/application/services/items.py` (`reconcile`,
`reconcile_held`, `reconcile_slot`) and their six callers (supply, outsource, manufacturing
task, replacement group, shipment task, reserving task), plus the two diffs it still writes by
hand (`allocation.py` `write`, `process.py` `_rewrite`). The RFC's other three origin cases
(acceptance, customer order, specification eBOM) no longer reconcile a collection: acceptance
only updates, customer-order lines are created once, and the eBOM diff is `process.py`'s. P1
built §5 parent-agnostic, with the §6 tests and the §7 recipe. The decision table is the design
this unit is measured against. Rows 7, 8 and 9 were `OPEN` and are settled here (D-180, D-182,
D-183). Every `LOCKED` row held as written, and row 6 held too (D-189).

**Drift count: 0.** Ten entries, D-180 to D-189: two `discovery`, eight `spec-gap`. Rows 7 to
9 were open by design and settled by the reading P0 scheduled, so their entries are
`spec-gap`: knowable before code, and left unanswered on purpose.

**Where each item lives.** The component is `ChildCollectionSync` and its result
`ChildCollectionChanges`, in
[`child_collection.py`](../src/forze_kits/aggregates/child_collection.py), exported from
`forze_kits.aggregates`. Tests: `tests/unit/test_forze_kits/test_child_collection.py` (mock),
`tests/integration/test_forze_postgres/test_pg_child_collection.py` (real unique constraints),
and `tests/unit/test_examples/test_child_collection.py` over the recipe's example
`examples/recipes/child_collection/app.py`. The recipe is
`pages/docs/recipes/reconcile-child-collection.md`. No published skill reference was added:
§7 gates it on the shape being settled, and rows 7 to 9 are still proposals.

## D-180 — A child is identified by a required, unique business key

- **Touches:** RFC 0050 §10 (first question) and decision row 7. `OPEN` — "a required business
  `key_field`, or a fallback for keyless collections".
- **RFC said:** "Answerable by looking at the nine origin cases: if any reconciles a keyless
  collection, §5.1's shape is wrong."
- **Found:** all six helper callers and both hand-written diffs match by a business key: an
  article id, a detail or revision id, or a pick's line, article and unit. None reconciles a
  keyless collection. The application's one keyless list, a process's stages, is matched by
  position when the build is unchanged and otherwise deleted and recreated whole
  (`process.py`). It never reaches the helpers. The helpers build both sides as dicts, so two
  lines or two rows with one key silently keep the last.
- **Because:** a key is what lets "changed" differ from "removed and another added"; the one
  collection without one is not reconciled at all.
- **Class:** `spec-gap` — settled by the reading P0 scheduled.
- **Consequence:** `key_fields` is required and an empty tuple is refused at construction. Two
  incoming commands with one key are refused (`validation`, `child_key_duplicate`), and two
  stored children with one key (`conflict`, `child_key_ambiguous`), before anything is written.
  No positional fallback exists.
- **Proposed row (RFC 0050, settles row 7):** `ASSUMED` — a child is identified by a required
  business key. A keyless collection is out of scope, and an ambiguous key on either side is
  refused rather than resolved.

## D-181 — The key is a tuple of fields, not one field

- **Touches:** RFC 0050 §5.1 (`key_field: str`) and row 7.
- **RFC said:** `key_field` is "the field identifying a child within the collection".
- **Found:** four of the six callers key on something no single stored field holds.
  Manufacturing and outsource lines key on `article_id`, a property returning `revision_id or
  subproduct_id`; replacement-group items on `detail_id or revision_id`; shipment picks on
  `(ref_item_id, revision_id, unit_id)`; reserving picks on `(ref_item_id, article, unit_id)`.
  The helpers take a callable per side for this. Each is a tuple of stored fields when a null
  counts as part of the key: `("revision_id", "subproduct_id")` keys a line holding exactly one.
- **Because:** field names can be checked at construction against the read model and the create
  command, which a callable cannot; a tuple covers every case read.
- **Class:** `spec-gap` — §5.1 was at the wrong altitude for the cases it was drawn from.
- **Consequence:** `key_fields: tuple[str, ...]`. A computed key, like `article_id`, is spelled
  as the fields it is computed from.
- **Proposed row (RFC 0050):** `ASSUMED` — the key is a tuple of stored fields read off both
  the stored child and the incoming command, with a null as part of the key. It replaces
  §5.1's `key_field`, which stands as written.

## D-182 — No ordering support: a position is a compared field like any other

- **Touches:** RFC 0050 §10 (second question), decision row 8 (`OPEN` — "index in the incoming
  list, a sparse ordering, or no ordering support in P1"), §5.1's `position_field` and §6's
  reorder test.
- **RFC said:** `position_field`, when set, receives each child's index in the incoming list.
- **Found:** no helper writes an index. Supply, outsource and manufacturing lines carry a
  client-sent `position`: required on the update DTO, optional on the create DTO, where the
  caller's own create mapping falls back to the index (`i if item.position is None else
  item.position`). The helpers compare it like quantity or price. Replacement items use
  `priority`, compared too; shipment and reserving picks have no order. Every `(parent,
  position)` constraint in the schema is `DEFERRABLE INITIALLY DEFERRED`, which is what lets an
  in-place renumbering commit. The rules do disagree, as §10 suspected, but outside the helpers:
  `process.py` deletes and recreates a BOM line whose position moved instead of updating it.
- **Because:** `position_field` would serve none of the callers, each of which owns its position.
- **Class:** `spec-gap` — settled by the reading P0 scheduled.
- **Consequence:** no `position_field`. A caller puts the position in its create commands and in
  `compare_fields`. A reorder updates every moved child, and the §6 reorder test asserts that
  set: moving the last of four first writes four, swapping two writes two. The recipe says a
  unique position must hold at commit (`UniqueTogether(holds="commit")`, a deferred constraint).
- **Proposed row (RFC 0050, settles row 8):** `ASSUMED` — no ordering support in P1. A position
  is the caller's field, compared like any other; a reorder is an update of each moved child.
  §5.1's `position_field` stands as written and is not built.

## D-183 — The delete path is inferred from the spec, and an unwired one is refused

- **Touches:** RFC 0050 §5.2 (current-only children) and decision row 9 (`OPEN` — the
  soft-delete registry when the spec carries `is_deleted`, or the caller declares it).
- **RFC said:** "inferring it is probably right and probably wants a refusal when the spec's
  soft-delete is not wired".
- **Found:** every origin child is hard-deleted with `kill_many`. The application strips the
  kill operation from child registries but keeps `hard_delete` on their specs, because the parent
  rewrites the rows; no child spec carries `is_deleted`. The soft path therefore has no origin
  caller. It is built because §5.2 commits to it and §6 tests it. The soft-delete registry is an
  operation surface (`DeleteDocument` writes `is_deleted=True` through `update`); the component
  runs inside an operation, so it writes the same flag through the port.
- **Because:** the spec already says which delete applies, so a declaration would only be a
  second place to get it wrong.
- **Class:** `spec-gap` — settled by the reading P0 scheduled.
- **Consequence:** a domain carrying `is_deleted` is soft-deleted with `update_many` at the
  revision read, and deleted children are excluded from the current read. Construction refuses
  such a spec when its read model does not store `is_deleted` or its update command cannot write
  it (`configuration`, `child_soft_delete_unwired`). Any other spec is hard-deleted, and one
  declaring `hard_delete=False` is refused at construction (`hard_delete_forbidden`), not at its
  first dropped child. A re-added key creates a new row, so a uniqueness over the key must skip
  deleted rows; the recipe says so.
- **Proposed row (RFC 0050, settles row 9):** `ASSUMED` — the delete path is inferred: soft when
  the child's domain carries `is_deleted`, hard otherwise. A soft-deletable spec that cannot
  read or write the flag, and a hard-delete spec that forbids hard deletes, are refused at
  construction.

## D-184 — Incoming children are the child's create commands, and a patch carries only what changed

- **Touches:** RFC 0050 §5.2 ("incoming only — a `KeyedCreate`"; "then, in one batch each:
  `kill_many`, `create_many`, `update_many`"). Unlisted in §11.
- **RFC said:** an incoming-only child is "a `KeyedCreate`", and creates go through
  `create_many`. The two do not fit: `KeyedCreate` pairs a caller-chosen primary key with a
  payload for `ensure_many`, while `create_many` takes plain create commands. §5 does not say
  what type the incoming list is.
- **Found:** the helpers take a `create` callback, because turning a line into a create command
  needs the parent id, the position fallback, and for two callers a lookup (subproducts, article
  kinds). They also take the update DTO type, which the spec already names, and write every
  compare field into each patch.
- **Because:** a create command already carries the parent, the key and every compared field,
  so it is the one value the component needs per child; the mapping stays with the caller.
- **Class:** `spec-gap` — §5.2 is inconsistent about it.
- **Consequence:** `reconcile(ctx, parent_id, incoming: Sequence[C])`. New children are created
  with `create_many` and get server ids. A command naming another parent is refused
  (`validation`, `child_parent_mismatch`). The patch is the spec's update command holding only
  the compare fields that differ. Mapping every line up front moves manufacturing's subproduct
  lookup from the new lines to all of them: one wider query, not a second one.
  The key and compare values now come from two models, which may type one field differently: a
  float against a stored decimal, a string against a stored enum, a naive datetime against the
  aware one a timestamptz column returns. Compared raw, each makes every save remove and
  recreate the child, or write it again. So each incoming key and compare value is read through
  the read model's bare field type (a pydantic `TypeAdapter` of its annotation, constraints
  left out), and a naive datetime on either side is read as UTC, as the guarantees reference
  says Postgres stores one. A value the read model cannot hold is refused (`validation`,
  `child_value_unreadable`). Refusing differing types at construction was the alternative; it
  would refuse the common float/decimal and string/enum pairs that coerce exactly, and could not
  see naive against aware, which is a property of the value. The patch still carries the
  command's own value, for the update command to validate.
  Construction refuses, each with its own `configuration` code, what the matching and the patch
  could not serve: a key or compare field the spec does not store (`lenient_read_fields`,
  `write_omit_fields`), which reads back as its default so two children would share a key
  (`child_field_not_stored`); a key field whose type may not hash, `Any` included
  (`child_key_unhashable`); a compare field that is a mapping, a nested model, a dataclass or
  `Any`, because an update merges into it key by key and has no replace mode, so a key the
  incoming value drops would stay stored and every later save would find the same difference
  (`child_compare_field_merged`); an update command requiring a field no patch carries
  (`child_update_requires_fields`); and a spec declaring `query_params`, since the children are
  read unparametrized (`child_spec_parametrized`). A list is replaced by an update and may be
  compared.
- **Proposed row (RFC 0050):** `ASSUMED` — the incoming list is the child's create commands, each
  naming the parent. Their key and compare values are read as the read model's field types,
  a naive datetime as UTC, before matching; each patch holds the compare fields that differ. A
  compare field an update would merge into rather than replace is refused at construction.

## D-185 — It returns what it wrote

- **Touches:** RFC 0050 §5.3. Unlisted: the RFC says what the component does not return (the
  parent), not what it does.
- **Found:** `reconcile_held`, which two of the six callers reach through `reconcile_slot`, moves
  stock from the rows it killed, the rows it created and each update's quantity delta. It reads
  the update's diff to skip a patch the store already held: "forze takes a stale `rev` whose
  patch matches the row as it stands". Without a result, such a caller would have to diff again.
- **Because:** the component is the only place that knows which rows each batch touched.
- **Class:** `spec-gap`.
- **Consequence:** `ChildCollectionChanges(removed, created, updated)`: removed rows as read,
  created rows as returned, and `(as read, as written)` pairs only for rows whose write changed
  something. Creates and updates therefore run with `return_new=True`, a re-read on stores that
  do not return rows from the write. Every child write is strict (`merge=False`, D-187), so the
  stale revision the origin helper relied on is refused, never merged: a pair cannot carry
  another writer's change, and `removed` cannot list a child another writer soft-deleted after
  the read, which a merge would have accepted as a write changing nothing. The empty diff left
  is a patch the domain normalizes to the stored value, which the tests use. The bulk port does
  not promise its results in input order, so updates are paired with the rows read by id, and
  `created` makes no order claim.
- **Proposed row (RFC 0050):** `ASSUMED` — `reconcile` returns the children removed, created and
  changed, the last as before-and-after pairs that leave out writes the store found already
  applied.

## D-186 — It refuses to run outside a transaction

- **Touches:** RFC 0050 §4 ("rides the ambient transaction, so a partial diff cannot commit")
  and §6 (transaction test). Unlisted: the RFC does not say what happens outside one.
- **Found:** outside a transaction each of the three batches commits on its own, so a refused
  update batch leaves the deletes and creates before it in place. Opening a scope inside the
  component would make its own batches atomic, but not atomic with the caller's parent write,
  and would need a route parameter.
- **Because:** atomicity with the parent is the caller's to give, so the component can only
  insist on it.
- **Class:** `spec-gap`.
- **Consequence:** `reconcile` raises `precondition` (`child_sync_outside_transaction`) when
  `ctx.tx_ctx.depth()` is 0. A transaction on one store does not cover a child port on another:
  each batch would commit alone, and the touch guarding a hard delete would release its locks
  before the delete. So `reconcile` then calls `ctx.tx_ctx.assert_enlisted` on the child's
  command port before reading, and a port writing on another connection is refused
  (`configuration`, `core.tx.not_enlisted`). A port that cannot report enlistment passes, as
  everywhere else that check runs. The recipe binds its operation with `bind_tx`.
- **Proposed row (RFC 0050):** `ASSUMED` — `reconcile` runs only inside a transaction its child
  port writes in, and refuses otherwise; it never opens one of its own.

## D-187 — Concurrency stays with the caller: no lock, and no error translation

- **Touches:** RFC 0050 §5.2. Unlisted.
- **Found:** two saves of one parent both read the children before either commits. The
  application handles this twice over: its handlers check the parent's revision before
  reconciling and touch the parent after, and `reconcile_held` turns a kill's `not_found` and a
  create's `conflict` into `conflict` (`stale_revision`). forze already offers
  `DocumentCommandPort.hold` over a `SerializedBy` key to serialize a read-then-write per owner.
- **Because:** which guard fits (a parent revision, a hold, a retry) depends on the app's specs;
  translating errors would hide a genuine uniqueness refusal behind "stale".
- **Class:** `spec-gap`.
- **Consequence:** the component takes no lock and translates nothing. The recipe touches the
  parent at the client's revision first, which refuses a stale save and, on Postgres, makes a
  second save wait on the row lock. It names `hold` as the alternative, and lists the error each
  concurrent loss raises. Every write to an existing child still carries the revision read: updates and soft
  deletes in their `KeyedUpdate`, and a hard delete through a `touch_many(ids, revs=...)` just
  before `kill_many`, which takes no revision. A child another writer changed since the read is
  refused (`revision_mismatch`) instead of deleted; the touch is one batched statement, and on
  Postgres its row locks hold the rows until the kill. A child another writer adds after the
  read is not seen.
  The check is strict: the soft-delete and update batches pass `merge=False`. By default a
  store keeping revision history merges a stale revision whose patch does not overlap the change
  made since, which would soft-delete a child another writer just changed and report an update
  pair carrying both writers' changes, so a stock handler would count the other writer's twice.
  `touch_many` with revisions is strict by its contract, as `touch` is. Postgres tests on a
  history-enabled spec pin each of the three.
- **Proposed row (RFC 0050):** `ASSUMED` — the component takes no lock and passes the ports'
  errors through; serializing saves of one parent is the caller's, by the parent's revision or
  a `hold`. Every write to an existing child is checked strictly against the revision read,
  never merged, and a hard delete by a touch at that revision first; a create carries none.

## D-188 — The mock enforces the uniqueness the ordering test needs

- **Touches:** RFC 0050 §6 ("against Postgres for the uniqueness-ordering case, which the mock
  cannot express"). Nothing in this unit changes the mock.
- **Found:** the in-memory store already enforces `UniqueTogether`, and has since 2026-09-19
  (#444), nine days after this RFC was written
  (`forze_mock/adapters/_document_command.py`, `_check_guarantees`). It refuses a duplicate
  tuple at the write, or at commit for `holds="commit"`, as a real index does.
- **Because:** the capability was added to the mock after the RFC, by other work.
- **Class:** `discovery`.
- **Consequence:** the decision-5 test runs on both stores. On the mock it declares
  `UniqueTogether(("order_id", "position"))`; on Postgres the table has a plain unique
  constraint the spec does not declare. Both fail when the delete and create batches are
  swapped, and both carry a control showing the store refuses the create while the old row
  exists. The order test uses a unique field outside the key, since a key both removed and
  re-added in one call is a match, not a delete and a create.
- **Proposed row (RFC 0050):** none.

## D-189 — Every origin caller touches the parent; row 6 holds until P2

- **Touches:** RFC 0050 decision row 6 (`ASSUMED` — the component does not touch or re-read the
  parent) and §12 P2.
- **RFC said:** "execution may depart if every real caller ends up writing the same parent
  touch, which would be evidence the boundary is in the wrong place".
- **Found:** all six callers end with `return await self.<parent>.touch(parent_id)`, and each
  of their handlers checks the parent's revision first (`require_rev`). The touch both marks the
  parent changed and returns the read model the handler returns.
- **Because:** folding the touch in would make the component return the parent, which is the
  stage question §12 gates on P2.
- **Class:** `discovery` — row 6 left this to execution.
- **Consequence:** row 6 stands. The recipe's handler touches the parent itself, at the client's
  revision and before reconciling (D-187).
- **Proposed row (RFC 0050):** none. P2 should take this as the evidence row 6 named: every
  origin caller touches the parent and guards its revision.

## Review findings — 2026-11-03

Review of the unit's first commit, before it was published.

| # | Severity | Finding | Status |
|---|---|---|---|
| R-1 | Bug | The children were read with `find_many` and no pagination, which the port does not promise returns every row | Fixed: read with `find_stream`. Through the shared document adapter a limitless `find_many` already scans every row, so the 10,000-row gateway cap did not reproduce: a Postgres test with read batches of ten passed before the fix and guards it now. A mock test whose `find_many` stops at two rows fails without the fix |
| R-2 | Bug | A hard delete carried no revision, so a child another writer changed since the read was deleted | Fixed (D-187): a `touch_many` at the revisions read precedes `kill_many`; mock and Postgres tests |
| R-3 | Bug | Keys and compare values were compared raw across two models, so a float against a decimal, a string against an enum, or a naive against an aware datetime churned every save | Fixed (D-184): incoming values are read as the read model's field types, naive datetimes as UTC; mock and Postgres tests |
| R-4 | Bug | Updates were paired with the port's results by position, which the port does not promise | Fixed (D-185): paired by id; `created` drops its order claim; a test reverses the port's results |
| R-5 | Test | No test for a stale revision on update or delete, a compare field cleared to `None`, or tenancy | Fixed: tests for each, on the mock; the hard-delete guard on Postgres too |
| R-6 | Docs | D-188 read as though the mock's `UniqueTogether` came with this unit | Fixed: reworded as pre-existing |

## Review findings — 2026-11-03 (PR #820)

| # | Severity | Finding | Status |
|---|---|---|---|
| R-7 | Bug | One command listed twice passed the duplicate-key check, and a new child's compare values were not read before the writes | Fixed: both refused before any write |
| R-8 | Bug | Only the transaction's depth was checked, so a child port on another store committed each batch alone | Fixed (D-186): `assert_enlisted` on the child port; a mock test with a port reporting itself unenlisted |
| R-9 | Bug | Updates and soft deletes used the default `merge=True`, so on a spec with history a concurrent change merged instead of conflicting | Fixed (D-187): `merge=False`; Postgres tests on a history spec for the update, the soft delete and the hard delete |
| R-10 | Bug | A mapping compare field kept a key the incoming value dropped, and every later save found the same difference | Fixed (D-184): refused at construction (`child_compare_field_merged`); the update port has no replace mode |
| R-11 | Bug | A key or compare field in `write_omit_fields` read back as its default | Fixed (D-184): refused with lenient fields (`child_field_not_stored`) |
| R-12 | Bug | A key field of an unhashable type failed only when hashed | Fixed (D-184): refused at construction (`child_key_unhashable`) |
| R-13 | Bug | A spec with `query_params` failed at its first read | Fixed (D-184): refused at construction (`child_spec_parametrized`) |
| R-14 | Bug | An update command requiring a field outside the patch raised a raw validation error at the write | Fixed (D-184): refused at construction (`child_update_requires_fields`) |
| R-15 | Bug | `removed` could list a child another writer soft-deleted after the read | Holds by R-9 (D-185): the strict write is refused (`revision_mismatch`); tested on the mock, with and without history |

## Decision-row outcomes — 2026-11-04 (RFC 0050)

The maintainer accepted D-180 to D-187 as proposed. D-180, D-182 and D-183 settle the `OPEN`
rows 7, 8 and 9; the other five are appended as rows 10 to 14. D-188 and D-189 proposed no
row, and row 6 holds until P2.

| RFC | Row | Outcome | Grade | Decision | From |
|---|---|---|---|---|---|
| 0050 | 7 | Accepted, settles the row | `ASSUMED` | A child is identified by a required business key; a keyless collection is out of scope, and an ambiguous key on either side is refused | D-180 |
| 0050 | 8 | Accepted, settles the row | `ASSUMED` | No ordering support in P1: a position is the caller's field, compared like any other, and a reorder updates each moved child | D-182 |
| 0050 | 9 | Accepted, settles the row | `ASSUMED` | The delete path is inferred, soft when the domain carries `is_deleted` and hard otherwise; an unwired soft delete or a forbidden hard delete is refused at construction | D-183 |
| 0050 | 10 | Accepted | `ASSUMED` | The key is a tuple of stored fields, read off both sides, with a null as part of the key | D-181 |
| 0050 | 11 | Accepted | `ASSUMED` | The incoming list is the child's create commands; key and compare values are read as the read model's types before matching, and each patch holds only the fields that differ | D-184 |
| 0050 | 12 | Accepted | `ASSUMED` | `reconcile` returns the children removed, created and changed, the last as before-and-after pairs | D-185 |
| 0050 | 13 | Accepted | `ASSUMED` | `reconcile` runs only inside a transaction its child port writes in, and never opens one | D-186 |
| 0050 | 14 | Accepted | `ASSUMED` | No lock and no error translation; every write to an existing child is checked strictly against the revision read | D-187 |

---

# Unit 18 · RFC 0079 P1 — invocation surface on metadata, logs and spans

Branch `feat/invocation-surface`. RFC 0079 P1 per §12: §5.1–§5.5, tests 1–8 of §6, and the §7
observability and integration docs. No P2 work: `AuditEntry` and the audit collection are
untouched, and §10 Q1–Q3 stay open. §10 Q4 was open and is decided here at the RFC's own lean
(D-200). This unit is measured against the decision table and the code as it stood at
`21146218b`. Decisions 1–9 hold as written; D-205 records the measurement decision 10 asks for.

**Drift count: 0.** Ten entries, D-200 to D-209: four `discovery`, six `spec-gap`. D-204
settles a case §5.3 never considered, metadata already bound around the inbox call, on the
fail-closed reading of Q4's "one owner per delivery".

**Where each item lives.** The field, `InvocationSurface`, the token check and the
`invocation_surface` log key (`SURFACE_KEY`) are in
[`context/invocation.py`](../src/forze/application/execution/context/invocation.py);
`mint_invocation_metadata(surface=)` in
[`ingress/invoke.py`](../src/forze/application/execution/ingress/invoke.py); the `unknown` log
binding at a top-level operation's entry in
[`operations/run/invoke.py`](../src/forze/application/execution/operations/run/invoke.py); the
span attribute in [`observability.py`](../src/forze/application/execution/observability.py).
Each boundary passes its own literal:

| Boundary | Site | Value |
|---|---|---|
| HTTP middleware | `forze_fastapi/middlewares/invocation.py`, `_decode_metadata` | `http` |
| WS command frame | `forze_fastapi/realtime/ws.py`, the frame's `invoke_at_ingress` | `websocket` |
| Socket.IO event | `forze_socketio/routing.py`, `_dispatch_event` | `socketio` |
| MCP tool call | `forze_mcp/dispatch.py`, `invoke_operation` | `mcp` |
| `forze ops call` | `forze_cli/ops/call.py`, the single call and each `--batch` line | `cli` |
| inbox | `forze_kits/integrations/inbox/consumer.py`, `process_with_inbox`, which now always binds | `inbox` |
| Temporal | `forze_temporal/interceptors/codecs.py`, `TemporalContextBinder.bind` | `temporal` |
| Inngest | `forze_inngest/execution/registration.py`, `_bind_invocation` | `inngest` |
| self-hosted durable | `forze_kits/integrations/durable/runner.py`, `_execute`, which now binds | `durable` |

Tests:

- `tests/unit/test_invocation_surface_guard.py`: the decision 5 sweep.
- `test_invocation_context.py`, `test_invocation_surface_logs.py` and
  `test_operation_telemetry.py` under `tests/unit/test_forze/application/execution/`: the
  vocabulary, logs and spans.
- `tests/unit/test_forze_kits/test_durable_invocation.py`: the durable binding and Q4's two
  tests.
- One surface test and its forgeries per boundary, in the existing suites:
  `test_middleware_context.py`, `test_realtime_ws_metadata.py`, `test_routing_metadata.py`,
  `test_mcp_server.py`, `test_ops_call.py`, `test_ops_batch.py`,
  `test_inbox_consumer_headers.py`, `test_interceptors_context.py` and
  `test_ig_identity_trust.py`.
- The nesting test in `test_agent_tools_dispatch.py`.
- The hop assertions in the RabbitMQ, SQS, Temporal and Inngest integration suites.

Docs: `running-in-prod/observability.md` holds the vocabulary and the token rule.
`integrations/fastapi.md`, `socketio.md`, `temporal.md`, `inngest.md`,
`data-events/events-sagas.md` (the inbox) and `data-events/durable-execution.md` name their
value. The `logging-metrics` and `inngest` references in `skills/forze-skills/` follow.

## D-200 — §10 Q4: a fresh execution id per durable attempt, the run id as correlation id

- **Touches:** §10 Q4, decision 9, §5.3's durable row.
- **RFC said:** Q4 is open. *Lean:* "a fresh execution id per attempt and the run id as the
  correlation id. The docs say a claim must begin and end within one attempt", matching #683's
  choice for Inngest. P1 adds two tests.
- **Found:** each claim of a run reaches `DurableFunctionRunner._execute` once, whether through
  `run_now` or `recover`, so minting there is minting per attempt. The runner spawns the body
  as a task, which copies the context, so a binding made in `_execute` reaches the body and
  the step journal. The mock store fences commit and release on the owner as the shipped
  stores do, and each of those has its own owner-fence conformance battery.
- **Because:** the lean is the Inngest precedent, and the execution id is what owns a claim. If
  an attempt shared an id with its predecessor, a superseded attempt could complete its
  successor's claim.
- **Class:** `spec-gap`: an open question, decided at its lean.
- **Consequence:** `_execute` binds `mint_invocation_metadata(surface=DURABLE,
  correlation_id=<run id>, causation_id=…)` next to the tenant, in one `bind`. Both Q4 tests
  pass, and both fail without the binding:
  1. A body begins a claim in a journaled step, its worker dies, and recovery replays the step.
     The new attempt's commit is refused with `conflict` ("claim reclaimed" on the mock).
  2. The first attempt overruns its lease and its claim's window. Its late commit is refused
     with `conflict`, the successor's commit lands, and a replay returns the successor's
     record.

  `durable-execution.md` says to begin and commit a claim inside one step.
- **Proposed row (RFC 0079):** `ASSUMED`: every self-hosted durable attempt binds a fresh
  execution id and the run id as its correlation id. A claim must begin and end within one
  attempt: one begun before a recovery and committed after it is refused with `conflict`.

## D-201 — A run id that is not a UUID becomes a derived correlation id

- **Touches:** §10 Q4 ("or the run id (a uuid7)").
- **RFC said:** the run id is a uuid7.
- **Found:** every shipped run store (Postgres, MongoDB, the mock) mints `str(uuid7())`, but
  `DurableRunRecord.run_id` is typed `str`. A custom store may use any string, and
  `InvocationMetadata.correlation_id` is a `UUID`.
- **Because:** a run id that does not parse cannot be used as the correlation id.
- **Class:** `discovery`.
- **Consequence:** `_run_correlation_id` returns `UUID(run_id)` when it parses, so on every
  shipped store a log line's `correlation_id` equals the run's id. Otherwise it returns
  `uuid5(<a fixed namespace>, run_id)`, as Inngest derives one from its run id, and every
  attempt of the run still shares it.
- **Proposed row (RFC 0079):** `ASSUMED`: the correlation id is the run id when it is a UUID,
  otherwise a UUIDv5 derived from it under a fixed namespace.

## D-202 — A durable attempt's causation is the in-process caller's execution id

- **Touches:** §10 Q4 and §5.4's durable row. The RFC is silent on the causation id.
- **Found:** `run_now` runs an attempt inside its caller, often an HTTP request with metadata
  bound, so the caller's execution id is in hand without any persistence. `recover` normally
  runs with no metadata bound. When it does run under an invocation, that invocation caused
  the attempt.
- **Because:** Inngest records the producer's execution id as the causation (#683), and this is
  the same link without the envelope. Carrying the *correlation* id across the hop stays out of
  scope (§8), because it needs a `DurableRunRecord` column.
- **Class:** `spec-gap`.
- **Consequence:** the causation is the execution id of the metadata already bound when
  `_execute` starts, read before the attempt binds its own, or
  `None` when nothing is bound. The run's logs lead back to the request that called `run_now`
  through the causation id.
- **Proposed row (RFC 0079):** `ASSUMED`: a durable attempt records the execution id of the
  invocation it runs inside, if any, as its causation. Nothing is persisted for it, so a
  recovered attempt has none.

## D-203 — `run_now` inside an invocation no longer inherits the caller's metadata

- **Touches:** §3 ("self-hosted durable runner | none"), §9 (the new bindings' effects).
- **RFC said:** the runner binds no metadata, and binding it "has effects beyond the surface":
  ids in logs and events, and claims that gain an owner.
- **Found:** "none" holds for recovery. Under `run_now` in a request, the body inherited the
  request's whole metadata: its execution id, correlation id and causation. A claim the body
  took was owned by the request.
- **Because:** the RFC read the runner's own code, which binds nothing, and not what a body
  inherits from its caller.
- **Class:** `spec-gap`: knowable from `run_now`'s callers before any code.
- **Consequence:** a body run by `run_now` now logs its own execution id and the run id as its
  correlation id, not the request's. A claim it takes belongs to the attempt. The causation
  links back to the request (D-202). The changelog gives this case a behaviour-change entry of
  its own.
- **Proposed row (RFC 0079):** `ASSUMED`: the durable runner rebinds metadata for every
  attempt, including a `run_now` inside another invocation. The caller is linked through the
  causation id only.

## D-204 — Every inbox delivery mints its own execution id, whatever is bound around it

- **Touches:** §5.3's inbox row ("the correlation id from the header or a fresh one, the event
  id as causation") and §10 Q4 ("The inbox is the same with one owner per delivery").
- **Found:** `process_with_inbox` used to keep the execution id of metadata bound around it,
  and `test_existing_consumer_execution_id_is_kept` pinned that. The framework's consumer
  runners bind none, so there each delivery already got a fresh execution id. An app's own
  consumer loop can bind one metadata around many deliveries, and §5.3 does not say what
  happens then.
- **Because:** an execution id owns idempotency claims. If deliveries shared the consumer's
  id, one delivery's late commit could land on another delivery's claim, the failure the
  durable fence (D-200) exists to prevent. Q4's "one owner per delivery" is read the
  fail-closed way: unconditionally. The bound metadata is still the context the delivery runs
  in, so its correlation id and execution id remain useful for tracing.
- **Class:** `spec-gap`.
- **Consequence:**
  - The execution id is always fresh. The earlier test is replaced by one asserting the
    opposite.
  - The correlation id comes from the `forze_correlation_id` header, else from the bound
    metadata, else it is fresh.
  - The causation id comes from the event-id header, else from the bound metadata's execution
    id, else it is `None`.
  - The surface is always `inbox`.

  Tests pin that two deliveries under one bound metadata get distinct execution ids and share
  its correlation id, and that a claim begun in delivery A is refused with `conflict` when
  delivery B commits it. All three fail on the previous code. The changelog's inbox entry
  marks the change to the bound case as a behaviour change.
- **Proposed row (RFC 0079):** `ASSUMED`: every inbox delivery binds a fresh execution id,
  even under metadata bound around the call, so it owns its own claims. The correlation id
  comes from the header, else the bound metadata, else it is fresh. The causation id comes
  from the event-id header, else the bound execution id.

## D-205 — Decision 10 measured: validation stays at construction

- **Touches:** decision 10, §5.5 ("The cost on the common path is one context-variable read").
- **Found:** measured on one host, pinned to one core, base `21146218b` against this branch:
  - **Construction.** `InvocationMetadata(...)` with the default surface costs about 450 ns,
    against about 340 ns before (the median of three runs of 200,000 constructions). That is
    about 110 ns of attrs validator overhead per invocation.
  - **Common path.** An empty-plan dispatch under bound metadata is unchanged at 2.5–2.7 µs.
  - **Unbound path.** An empty-plan dispatch with no metadata goes from about 2.5 µs before
    to 3.3–3.6 µs after: roughly +1 µs, or +30–45%, on every top-level dispatch with no
    metadata bound. The difference is the structlog bind and reset of
    `invocation_surface="unknown"`. Measured alone, `bind_contextvars` plus
    `reset_contextvars` for one key costs about 740 ns, against about 130 ns for a raw
    `ContextVar` set and reset (structlog 26.1.0).
  - **The gate.** The CONTRIBUTING gate comparator passes over the full `perf_gate` subset.
    Two rows exceed 15%: `test_dispatch_hookless_benchmark` (+16.8%) and
    `test_invoke_hookless_benchmark` (+17.0%). Both run unbound and sit below the 1 ms floor,
    so the gate reports them for trend only. `test_invoke_direct_baseline_benchmark` runs no
    code this change touches and moved +5.8%, so the noise is about 6%.
- **Because:** decision 10 moves validation only if it regresses the gate, and it does not.
  The unbound binding cannot simply be dropped: §5.5 ("Emitted even when no metadata is
  bound") and decision 8 require the field on every operation, so its absence cannot stand
  for `unknown`. No cheaper public path exists. `merge_contextvars` finds a field by its
  `ContextVar`'s name, and a variable of the framework's own under that name would race
  structlog's private registry for the same key.
- **Class:** `discovery`.
- **Consequence:** validation stays in `InvocationMetadata`'s validator: a set lookup first,
  then the pattern. The unbound binding stays at a top-level operation's entry, and its cost
  is accepted. It falls only on operations run outside any boundary: harnesses, DST, and an
  app's own direct `run_operation` calls. Every framework boundary binds metadata, and that
  path is unchanged. Two new gated benchmarks guard both costs:
  `test_dispatch_hookless_bound_metadata_benchmark` and `test_mint_invocation_metadata_benchmark`.
- **Proposed row (RFC 0079):** `ASSUMED`: the `unknown` surface is bound per top-level
  operation with no metadata, through structlog's public API, at about 1 µs a dispatch.
  Validation stays at construction (decision 10 held). A cheaper alternative would be a
  processor in `configure_logging` that fills `invocation_surface="unknown"` on lines logged
  inside an operation with no metadata. It costs nothing at dispatch, but it reaches only apps
  that use `configure_logging`. It is left for the author, since it changes the logging
  configuration.

## D-206 — What the token check refuses, and what its error says

- **Touches:** §5.1 ("Anything else raises `configuration` with code
  `invocation_surface_invalid`"). The RFC is silent on the message and on non-string values.
- **Found:** `surface` is typed `str`, but nothing stops a caller passing `None` or a number.
  A token computed from a request, which the docs forbid, could carry personal data.
- **Class:** `spec-gap`.
- **Consequence:** any value that is not a `str` is refused with the same code. The message
  states the pattern and says the value must be a literal. It does not echo the value. A value
  is stored as passed, so a framework boundary's metadata holds the `InvocationSurface`
  member, a `str` subclass. Logs, spans and equality checks see the plain value.
- **Proposed row (RFC 0079):** none.

## D-207 — The decision 5 sweep checks each site's own member, and its own coverage

- **Touches:** decision 5 and §6 test 2 (the sweep, with one exemption).
- **RFC said:** the sweep fails when a framework call site of `mint_invocation_metadata` or
  `InvocationMetadata(` passes no `surface`. It exempts the Inngest envelope decode.
- **Found:** "passes a `surface`" would accept a boundary that passes another boundary's value
  or one computed at run time. The body of `mint_invocation_metadata` itself constructs
  `InvocationMetadata` and forwards its parameter. And a sweep over a set of sites passes
  vacuously when a boundary stops minting.
- **Class:** `spec-gap`.
- **Consequence:** the guard maps each boundary file to its `InvocationSurface` member. Every
  minting call in that file must pass exactly that member as a literal attribute. Two files
  are exempt per call, not wholesale, and each names the one form its calls may take:
  - The Inngest envelope decode (`forze_inngest/adapters/context.py`) builds metadata from
    caller data, so its calls must pass no `surface` at all.
  - The minting function's own body may pass only `surface=surface`.

  A `**` splat in a minting call counts as passing a surface. A second test fails when a
  mapped boundary or an exempt site no longer mints at all. Sabotage runs confirmed the guard:
  `InvocationSurface.CLI` at the MCP site fails it, and so does `surface=raw["surface"]`
  added to the envelope decode.
- **Proposed row (RFC 0079):** none.

## D-208 — How tests 4 and 8 reach their hops

- **Touches:** §6 tests 4 (hops) and 8 (the new bindings).
- **RFC said:** "An HTTP operation publishes an event that `process_with_inbox` consumes", and
  "A Temporal activity started from HTTP". Durable runs and header-less inbox messages "carry
  `execution_id` and `correlation_id` in their log lines and in the events they publish".
- **Found:** the end-to-end hops already exist as integration tests: the RabbitMQ and SQS
  envelope-tracing suites (outbox, relay, broker, `process_with_inbox`) and the Temporal
  time-skipping suite. In each, the publisher binds metadata directly, not through the FastAPI
  middleware.
- **Class:** `discovery`.
- **Consequence:**
  - **Test 4.** Those suites now bind the publisher's metadata with surface `http`. They
    assert that the consumer records `inbox` and the activity records `temporal`, each under
    the publisher's correlation id. The Inngest end-to-end suite asserts `inngest` the same
    way. The HTTP middleware's own value has its unit test, and test 5 (nesting) runs through
    the real middleware.
  - **Test 8.** Inside the handler or body, the test reads the structlog context and builds an
    event through `InvocationOutboxEnricher`. Outbox staging calls that same object, so the
    test needs no outbox route.
- **Proposed row (RFC 0079):** none.

## D-209 — A claim a crashed delivery left pending blocks its redelivery until the TTL

- **Touches:** §10 Q4 ("The inbox is the same with one owner per delivery") and §7 (the inbox
  page). The RFC does not say what a delivery's crash leaves behind.
- **Found:** a crash rolls back the delivery's transaction, and with it the inbox's dedup mark,
  so the message is redelivered. A claim the handler took in a store outside that transaction
  survives, owned by the dead delivery, and the redelivery has an execution id of its own
  (D-204). Every store refuses a live pending claim, and frees it only once its TTL lapses:
  - the mock (`forze_mock/adapters/idempotency.py:152`, `:164`);
  - Redis (`SET NX` with `ex=ttl`, `forze_redis/adapters/idempotency.py:149`, `:199`);
  - MongoDB (`expires_at = now + ttl`, `forze_mongo/adapters/idempotency.py:140`, `:181`);
  - Postgres (it reclaims only `WHERE expires_at <= now()`,
    `forze_postgres/adapters/idempotency.py:381`).

  On Postgres a statement joins the transaction already bound to its client
  (`_statement_conn`, `forze_postgres/kernel/client/client.py:762`), so a claim on the
  inbox's own client rolls back with the crash and blocks nothing.
- **Because:** this is the same at-least-once gap `inngest.md` documents for Inngest, and the
  inbox page did not say it.
- **Class:** `discovery`.
- **Consequence:** `data-events/events-sagas.md` says a claim in a store outside the
  delivery's transaction outlives a crashed delivery. Its redelivery's claim on the same key
  gets `conflict` until the pending claim's `IdempotencySpec.ttl` expires. A unit test pins it
  on the mock: a failed delivery's claim makes the redelivery fail with `conflict`, and once
  the claim expires the next delivery runs.
- **Proposed row (RFC 0079):** none.

## Decision-row outcomes — 2026-11-04 (RFC 0079)

The maintainer accepted D-200 to D-205 as proposed. D-200 settles §10 Q4 at its lean. The
table had no `OPEN` row for the question, only row 9's pointer to it, so D-200 is appended
with the rest as rows 17 to 22. For D-205 the maintainer chose the structlog bind at a
top-level operation's entry, as built, over the `configure_logging` processor the entry left
open: the processor costs nothing at dispatch but reaches only apps that use
`configure_logging`. D-206 to D-209 proposed no row.

| RFC | Row | Outcome | Grade | Decision | From |
|---|---|---|---|---|---|
| 0079 | 17 | Accepted | `ASSUMED` | Every self-hosted durable attempt binds a fresh execution id and the run id as its correlation id; a claim must begin and end within one attempt | D-200 |
| 0079 | 18 | Accepted | `ASSUMED` | The correlation id is the run id when it is a UUID, otherwise a UUIDv5 derived from it | D-201 |
| 0079 | 19 | Accepted | `ASSUMED` | A durable attempt's causation is the execution id of the invocation it runs inside, if any; nothing is persisted for it | D-202 |
| 0079 | 20 | Accepted | `ASSUMED` | The durable runner rebinds metadata for every attempt, a `run_now` inside another invocation included; the caller is linked through the causation id only | D-203 |
| 0079 | 21 | Accepted | `ASSUMED` | Every inbox delivery binds a fresh execution id, even under metadata bound around the call | D-204 |
| 0079 | 22 | Accepted, **the bind over the processor** | `ASSUMED` | The `unknown` surface is bound per top-level operation with no metadata, through structlog's public API; validation stays at construction | D-205 |

---

# Unit 15 · RFC 0078 follow-up — a namespace created after a tenant's first read

Branch `fix/duckdb-routed-missing-namespace`. A follow-up to Unit 12, prompted by the first
live consumer of the DuckLake path: an API process serves dynamic reads through
`RoutedDuckDbClient` over `DuckLakeTenantCatalog`, while a worker in another process builds
each tenant's `silver` and `gold` with SQLMesh, and nothing calls `evict_tenant`. D-026 says a
namespace an instance found missing stays missing, and was proven on Iceberg only. Had DuckLake
done the same, a read served before a tenant's first build would fail until the process
restarted, and it would fail as `dynamic_read_statement_invalid`, which reads as a bad plan.
Every probe below ran on `duckdb==2.0.0` and `duckdb==1.5.6`, against Postgres 18.

**Drift count: 0.** Six entries, D-170 to D-175: two `discovery`, four `spec-gap`. Product code changes in three places. The shared taxonomy gains
`NAMESPACE_MISSING_CODE` and `namespace_missing`. `DuckDbClient.run_dynamic` raises that code
when its `USE` fails with a `CatalogException`, and the DuckDB adapter adds the route, or maps
a catalog refusal in it to `dynamic_read_permission_denied`. `RoutedDuckDbClient`'s docstring
narrows D-026 to Iceberg.

**The consumer gates its reads anyway.** A read-only look at it: every lake read first loads
the tenant's active spec, which refuses (`no_active_spec`) until an apply has succeeded, and
the worker records success only after the SQLMesh process exits cleanly. So a read before the
first build does not reach the lake there. The fix below does not depend on that.

**Where each item lives.** The `USE` refusal is in `DuckDbClient.run_dynamic`, its mapping in
`_core_error` of `forze_duckdb/adapters/dynamic_read.py`. Integration tests:

- `test_ducklake_routed_reads.py`, class `TestTenantReads`:
  `test_a_namespace_or_table_created_after_a_miss_is_seen_at_the_next_statement` (D-170) and
  `test_a_route_whose_namespace_is_not_built_says_so` (D-171).
- `test_lake_routed_reads.py`, class `TestPool`: `test_a_restored_grant_needs_an_evict_to_be_seen`
  (D-026), which now expects the new code for the miss that sticks, and
  `test_a_table_created_after_a_miss_in_a_found_namespace_is_read_next`, D-026's table half on
  the routed path.
- `test_lake_routed_reads.py`, class `TestTaxonomy`:
  `test_a_revoked_grant_is_refused_at_the_next_statement` (both codes after a revocation) and
  `test_a_namespace_the_warehouse_never_had_is_unavailable_after_one_lookup` (Iceberg's lazy
  `USE`).
- `test_pg_dynamic_read_integration.py`:
  `test_a_missing_query_schema_surfaces_as_an_undefined_relation` (D-174).

Unit tests are in `test_duckdb_run_dynamic.py`, `test_duckdb_dynamic_read_wiring.py` and
`test_dynamic_read_taxonomy.py`.

## D-170 — A DuckLake instance keeps no miss: D-026 is Iceberg's

- **Touches:** RFC 0078 §2.4 (forced eviction), and D-026 with its proposed row, which the
  routed client's docstring and the docs applied to every catalog.
- **RFC said:** nothing about DuckLake. §2.4 lists the reasons to evict. D-026 found that an
  Iceberg instance caches a missing namespace for its life, and proposed that every namespace
  creation be followed by `evict_tenant`.
- **Found:** on both builds, an instance that failed `USE lake.later`,
  `SELECT … FROM lake.later.t` and `SELECT … FROM lake.gold.later_table` reads all three at its
  next statement once another DuckDB instance creates the schema and the tables. Nothing is
  evicted or rebuilt: the pool holds the same instance. A held instance also reads a new table
  in a schema it read before, which Unit 12's battery already pinned.
- **Because:** DuckLake reads its catalog from the metadata database at each transaction's
  snapshot. It keeps no schema set per attach, as duckdb-iceberg does.
- **Class:** `discovery`.
- **Consequence:** D-026's rule is narrowed to Iceberg in the docstring and the docs. The
  routed client gains no automatic eviction. DuckLake does not need one. On Iceberg it would
  rebuild an instance (a token request, an `ATTACH`, an attestation) on every request to a
  namespace that stays missing, so it needs a bound and a design of its own, and no Iceberg
  consumer asks for it yet. A test pins DuckLake's answer, so an extension bump that starts
  caching fails there first.
- **Proposed row (RFC 0078):** `ASSUMED` — the evict-after-namespace-creation rule (D-026) holds
  for Iceberg catalogs only. A DuckLake instance reads a schema or table at the next statement
  after it is created.

## D-171 — An unavailable namespace is `dynamic_read_namespace_missing`, a `precondition`

- **Touches:** RFC 0078 §4.5 ("existing codes"), decision 13 ("same … taxonomy as Postgres"),
  and D-034's consequence ("every statement on the route is `dynamic_read_statement_invalid`").
- **RFC said:** a `CatalogException` is `dynamic_read_statement_invalid`. §4.5 predates the
  route's `USE lake.<namespace>` (D-034), which can fail before the statement is classified.
- **Found:** an unavailable namespace failed every statement on the route with the code a typo
  in one of them gets. When the `USE` fails, it raises a `CatalogException` reading
  `SET schema: No catalog + schema named "lake.<namespace>" found`, on both builds and both
  catalogs. When it fails differs:
  - on a DuckLake, at once, for a schema the lake does not hold;
  - on Iceberg, the `USE` accepts an unknown namespace, and a statement that reads no table runs.
    The first lookup inside it fails as a missing table, and the miss is then cached (D-026), so
    every later `USE` fails. A grant revoked after the instance resolved the namespace goes the
    same way: the first statement fails on its table (`schema "gold" does not exist`), every one
    after it on the `USE`. A grant revoked before the instance first looked inside the namespace
    lets the `USE` pass too.

  No probe made the `USE` raise a refusal (a 401, a 403, a Lakekeeper `NotFound_404`). A
  principal Lakekeeper hides the warehouse from fails at `ATTACH`, as
  `duckdb_session_setup_failed` (battery 16), so it never reaches the `USE`.
- **Because:** the namespace is the route's configuration and the tenant's state, not the
  caller's input.
- **Class:** `spec-gap`.
- **Consequence:** `run_dynamic` raises `dynamic_read_namespace_missing` when its `USE` raises
  `CatalogException`, with the engine's message in its details. It tells by the step that
  failed, not by the message. The adapter adds the route and the namespace. It first checks the
  message against the refusal markers the other paths use (`_CATALOG_REFUSALS`,
  `_HTTP_REFUSAL`), and maps a match to `dynamic_read_permission_denied`, so a catalog refusal
  at the `USE` would never read as a missing namespace. A unit test drives that branch, since no
  engine produced it.

  The code does not say whether the namespace is absent, not built yet, or withheld from the
  tenant: its message names all three. On Iceberg a withheld namespace and an absent one look
  the same to the engine anyway. Telling them apart would answer "does this exist?" to a
  tenant without the grant, the question RFC 0059's non-disclosing denials leave unanswered.

  The kind is `precondition`. `egress.py` maps it to HTTP 400, with details shown and not
  retryable (`_EXC_KIND_POLICY`, `_EXC_KIND_HTTP_STATUS`); the mock server's control plane maps
  it to 400 too. The alternatives:
  - `validation` would blame the statement, which is what the code exists to avoid;
  - `not_found` (404) reads as a missing route, and a non-disclosing posture merges it with
    authorization;
  - `configuration` (500) would page an operator for each tenant read before its first build,
    which is a normal state;
  - `unavailable` is retryable, and a tenant that is never built stays so.

  A misspelled namespace gives the same code for every tenant, which tells it apart. On Iceberg
  a revoked grant now gives this code from the second statement on. The code joins the shared
  taxonomy beside `dynamic_read_role_unavailable`, which only Postgres raises; only DuckDB
  raises this one (D-174). A caller that matched `dynamic_read_statement_invalid` for this case
  sees the new code, and the changelog marks it a behaviour change.
- **Proposed row (RFC 0078):** `ASSUMED` — a route's namespace the tenant's warehouse does not
  make available, absent or withheld alike, is `dynamic_read_namespace_missing`
  (`precondition`) once the `USE` fails; a catalog refusal there is
  `dynamic_read_permission_denied`. This overrides §4.5's "existing codes" for that row, and
  §4.5 stays as written.

## D-172 — A missing table stays `dynamic_read_statement_invalid`

- **Touches:** §4.5 (`CatalogException` (relation does not exist)), and the shared taxonomy's
  rule that an undefined relation is the caller's malformed request.
- **RFC said:** a missing relation is `dynamic_read_statement_invalid`.
- **Found:** with a trusted compiler, a table the statement names can be missing because the
  tenant's build has not made it yet, which is the tenant's state, as in D-171. Nothing in the
  engine's answer tells that apart from a compiler that names the wrong table.
- **Because:** the statement names the table. The plane's differential compares codes across
  engines, and Postgres reports an undefined relation (`42P01`) as
  `dynamic_read_statement_invalid`.
- **Class:** `spec-gap`.
- **Consequence:** unchanged. A split for DuckDB alone would fail one plan with two codes on two
  engines. On a DuckLake, a table created later is read at the next statement (D-170), so the
  state heals without eviction. An application that wants to say "not built yet" checks its own
  build record before the read, as the consumer does.
- **Proposed row (RFC 0078):** `ASSUMED` — a relation the statement names that does not resolve
  stays `dynamic_read_statement_invalid` on every engine. "Not built yet" is the application's to
  check before it reads.

## D-173 — A dynamic read's error detail carried the engine's name guesses

- **Touches:** RFC 0078 §3.5 (no cross-tenant read) and §4.5, whose
  `dynamic_read_statement_invalid` carries the engine's message in details the caller sees.
- **RFC said:** nothing about the message. The adapter put all of it in the detail.
- **Found:** a parser, binder or catalog error can end with the engine's guess at the name the
  statement meant. The guess draws on every attached catalog, not only the tenant's lake, so it
  could name relations outside it. Names only, never rows.
- **Because:** the engine builds its suggestions before, and apart from, any grant check.
- **Class:** `discovery`.
- **Consequence:** shipped separately as a security fix (#818): the adapter drops the guess,
  which the engine prints on a line of its own, and keeps the rest of the message and its
  pointer into the caller's statement. Analytics SQL is the application's, and its errors reach
  the application unchanged.
- **Proposed row (RFC 0078):** `ASSUMED` — a dynamic read's error detail carries the engine's
  message without its name guesses, which can reach outside the tenant's lake.

## D-174 — A missing namespace gets a different code on Postgres

- **Touches:** decision 13 ("same port, spec, caps and taxonomy as Postgres"), §5.3 (swap by
  wiring), and D-171.
- **RFC said:** the taxonomy is the same on both engines, so a swap is wiring plus dialect.
- **Found:** a Postgres route's `query_schema` is issued as `SET LOCAL search_path`, which
  accepts a schema that does not exist. The statement then fails on its relation (`42P01`), as
  `dynamic_read_statement_invalid`. A DuckDB route over the same unbuilt tenant gets
  `dynamic_read_namespace_missing`, at once on a DuckLake and from the second statement on
  Iceberg.
- **Because:** Postgres resolves the schema lazily, at the relation; DuckDB's `USE` checks it.
- **Class:** `spec-gap`.
- **Consequence:** Postgres is unchanged: checking the schema there would add a catalog query
  to every read. The difference is documented beside the dynamic-read page's error table and
  pinned by a Postgres test. A caller that swaps engines and branches on "not built" handles
  both codes.
- **Proposed row (RFC 0078):** `ASSUMED` — a missing namespace is
  `dynamic_read_namespace_missing` on DuckDB and `dynamic_read_statement_invalid` on Postgres.
  Decision 13's "same taxonomy" holds for every other refusal.

## D-175 — The mock and the conformance battery never raise `dynamic_read_namespace_missing`

- **Touches:** §4.6 (mock parity: a mock handler scripts engine refusals by raising the same
  factories).
- **RFC said:** engine-specific refusals are real-leg facts, and the mock reaches them only when
  a handler raises the factory.
- **Found:** `forze_mock`'s dynamic-read adapter has no namespace, and the shared conformance
  battery (`tests/support/dynamic_read_conformance.py`) has no missing-namespace case. Neither
  raises the new code. The same holds for `dynamic_read_role_unavailable`, which only Postgres
  raises.
- **Because:** parity is by design here: the mock is the shell's oracle, not an engine's.
- **Class:** `spec-gap`.
- **Consequence:** an application that tests a "not built yet" path against the mock scripts it
  with `namespace_missing(route, namespace=…)`, exported from
  `forze.application.integrations.dynamic_read`. The DuckDB legs pin the real code.
- **Proposed row (RFC 0078):** `ASSUMED` — the mock does not model namespaces; a handler
  scripts `dynamic_read_namespace_missing` by raising its factory, as for every engine-specific
  refusal.

## Review findings — 2026-11-03

A review of the branch before publishing. Each finding was fixed in place above.

| # | Severity | Finding | Status |
|---|---|---|---|
| R-1 | High | The `USE` step reported every `CatalogException` as a missing namespace, so a catalog refusal raised there would be misreported | Fixed: the adapter checks the engine's message against the refusal markers first and maps a match to `dynamic_read_permission_denied`. Probes on both builds found no refusal at the `USE` (D-171) |
| R-2 | Medium | Only the first statement after a revoked Iceberg grant was pinned | Fixed: the later statement's `dynamic_read_namespace_missing` is pinned beside it |
| R-3 | Medium | The message said the namespace "may not have been built yet", wrong when a grant is the cause | Fixed: "not available to the tenant: missing, not built, or not readable", and D-171 says why the code does not distinguish them. The HTTP mapping it cited (400, not retryable) was checked against `egress.py` and holds |
| R-4 | Low | The docs said a table created later in a found namespace is read next, in the Iceberg list, proven only on DuckLake | Fixed: the routed Iceberg battery now pins it too; D-026's engine probe already did |
| R-5 | Low | Postgres reports a missing schema as `dynamic_read_statement_invalid`, so the code differs per engine | Recorded as D-174, documented and pinned |
| R-6 | Low | The client fell back to the catalog's name as the namespace | Fixed: no `namespace` detail when the `USE` names a catalog alone |
| R-7 | Low | The mock and the conformance suite do not raise the new code | Recorded as D-175 |

## Decision-row outcomes — 2026-11-04 (RFC 0078)

The maintainer accepted D-170 to D-175 as proposed, now RFC 0078 §10 rows 15 to 20. That
table grades in a lowercase State column, so each row reads `assumed`.

| RFC | Row | Outcome | Grade | Decision | From |
|---|---|---|---|---|---|
| 0078 | 15 | Accepted | `ASSUMED` | The evict-after-namespace-creation rule (D-026) holds for Iceberg catalogs only; a DuckLake instance reads a new schema or table at its next statement | D-170 |
| 0078 | 16 | Accepted | `ASSUMED` | A namespace the tenant's warehouse does not make available is `dynamic_read_namespace_missing` (`precondition`) once the `USE` fails; a catalog refusal there is `dynamic_read_permission_denied` | D-171 |
| 0078 | 17 | Accepted | `ASSUMED` | A relation the statement names that does not resolve stays `dynamic_read_statement_invalid` on every engine | D-172 |
| 0078 | 18 | Accepted | `ASSUMED` | A dynamic read's error detail carries the engine's message without its name guesses | D-173 |
| 0078 | 19 | Accepted | `ASSUMED` | A missing namespace is `dynamic_read_namespace_missing` on DuckDB and `dynamic_read_statement_invalid` on Postgres | D-174 |
| 0078 | 20 | Accepted | `ASSUMED` | The mock does not model namespaces; a handler scripts the code by raising its factory | D-175 |

---

# Unit 17 · RFC 0028 W4 — route resource policy, split out ahead of W1

Branch `feat/route-timeout-defaults`. RFC 0028 §6 and §6.1, for the engines that have
registered routes today: Postgres analytics and procedures, and ClickHouse, BigQuery and
DuckDB analytics. From §7 and §8: battery item 5 (the timeout fires on a real server, maps
to the shared taxonomy, the connection is reused) on Postgres analytics and procedures,
ClickHouse and DuckDB; item 7's non-positive-timeout refusal on every config; and P1's own
case, a read with no option bounded by its route and a per-call timeout above it clamped
down. Not built: W1–W3, `ProcedureCapabilities`, and battery items 1–4, 6, 8 and 9, which
belong to the adapters W1–W3 add. RFC 0015's vocabulary is reused as §6 says: a mandatory
positive timeout, on by default, with no `unlimited` spelling.

**Drift count: 1.** Ten entries, D-190 to D-199: one `drift` (D-190), seven `spec-gap`, two
`discovery`. Decisions 6 and 6a are built as written. Decision 8 (re-verify §2 at pickup)
is honoured for the timeout row only, by D-191, D-198 and D-199. Two reviews followed the
first commit. The first amended D-191 and D-193 and rewrote D-195 to D-197; the second
replaced three of those fixes with simpler ones and reverted the autocommit bound (D-196);
a third narrowed when a pipelined read closes its connection (D-195). Their findings close
the unit, including the designs that were superseded.

**Where each item lives.** The shared rule is `route_timeout` and `validate_route_timeout`
in [`adapter_common.py`](../src/forze/application/integrations/analytics/adapter_common.py),
with `DEFAULT_ROUTE_TIMEOUT`. Each engine's `*QueryConfig` carries `timeout`, and its
adapter's `_run_timeout` (`_timeout` on Postgres) applies the rule. The Postgres bound is
built by `local_settings_statement` and `scoped_local_settings` in
[`session_settings.py`](../src/forze_postgres/kernel/client/session_settings.py). Analytics
reads send it through `PostgresClient.fetch_all_scoped`; procedures through
`scoped_local_settings` in
[`procedure/adapter.py`](../src/forze_postgres/adapters/procedure/adapter.py). The
ClickHouse check is `ClickHouseAnalyticsConfig.validate_against_client` against the port's
`query_timeout_limit`; the BigQuery deadline is in `BigQueryClient.run_query`. Tests:
`tests/unit/test_forze/application/integrations/analytics/test_adapter_common.py`, the
per-engine adapter unit tests (the shared battery is
`assert_every_read_is_bounded_by_the_route_timeout` in `tests/support/analytics_options.py`;
DuckDB's runs on the real in-process engine), `test_session_settings.py`,
`test_ch_deps.py` and `test_bigquery_client_unit.py`,
`tests/integration/test_forze_postgres/test_pg_route_timeouts.py` and
`tests/integration/test_forze_clickhouse/test_clickhouse_analytics_integration.py`.

## D-190 — W4 runs ahead of W1, as its own phase

- **Touches:** RFC 0028 §8 P1 and §6. Decision 6a covers what W4 does, not when.
- **RFC said:** P1 is "W1 ClickHouse + capabilities + W4 policy including §6.1 read-route
  defaults", ClickHouse first because "Gold-on-ClickHouse is the likeliest first consumer".
- **Found:** no consumer project uses ClickHouse or BigQuery. The one analytics consumer,
  erp-backend, registers seven Postgres analytics reads with no bound, and its deployment
  sets no server `statement_timeout`. That is §6.1's hazard in a running service, on an
  engine P1 does not name.
- **Because:** the consumer P1 was ordered for did not appear, and the gap §6.1 describes is
  open on Postgres today. W4 needs nothing from W1 except the capability matrix, and no
  engine in scope here fails to enforce a timeout (D-196).
- **Class:** `drift`. §8 covered the order, and it was built otherwise.
- **Consequence:** W4 ships for every engine with a registered read or procedure route.
  `ProcedureCapabilities` is not built: it is W1's, and nothing in this unit would report
  `enforces_statement_timeout=False`. §6's bullet giving BigQuery procedure routes
  `maximum_bytes_billed` waits for W2, since no BigQuery procedure config exists. RFC 0028's
  Status line records W1–W3 as parked with the trigger "a ClickHouse or BigQuery consumer";
  RFC 0029 and RFC 0030 are marked parked on their own Status lines.
- **Proposed row (RFC 0028):** `ASSUMED` — W4, including §6.1, ships ahead of W1 as its own
  phase, for every engine with a registered read or procedure route. W1–W3 wait for a
  ClickHouse or BigQuery consumer.

## D-191 — The warehouse clients bounded reads already, and cut routes longer than their own timeout

- **Touches:** RFC 0028 §6.1 and decision 6a.
- **RFC said:** `AnalyticsRunOptions["timeout"]` "is per-call and defaults to `None`", "so
  the shipped default for a registered analytics read is *unbounded*".
- **Found:** true of Postgres and DuckDB, not of the two warehouses. The ClickHouse client
  sends `ClickHouseConfig.timeout` (60 s by default) as `max_execution_time` on every query
  that names no timeout (`__timeout_sec` in
  [`client.py`](../src/forze_clickhouse/kernel/client/client.py)). The BigQuery client bounds
  its HTTP calls and its job polling by `BigQueryConfig.timeout`, also 60 s. On every engine,
  though, a per-call timeout replaced the default instead of being capped by it, so a caller
  could raise it without limit. Postgres sent nothing when the option was absent, and the
  DuckDB client set no deadline for `timeout=None`. Found in review: the clients also cut a
  longer timeout short. ClickHouse's HTTP read timeout is fixed per client at
  `ClickHouseConfig.timeout` (clickhouse_connect has no per-request one), so a 10-minute
  route on a 60 s client failed at the socket, "Timeout on reading data from socket", before
  the server's `max_execution_time` fired. BigQuery's polling stopped after
  `max_poll_attempts` (240 polls of 250 ms) whatever the timeout, and counted polls, not
  time, though each poll is an RPC.
- **Because:** the RFC read the adapters and the configs, not the clients beneath them.
- **Class:** `spec-gap`. Reading the client shows it.
- **Consequence:** on ClickHouse and BigQuery a query's timeout now comes from its config,
  so a client `timeout` other than 60 s no longer governs queries; ingest still uses the
  client's. A ClickHouse query may not allow longer than its client's
  `ClickHouseConfig.timeout`: the deps module refuses such a route at wiring
  (`clickhouse_read_timeout_too_short`, naming the route, both values and the fix). A plain
  client is configured only at startup, so for it the check also runs when the route first
  resolves; a routed client is checked against the config its tenant clients are built
  from. The transport waits the client's timeout plus 5 s, so the server's
  `TIMEOUT_EXCEEDED` arrives before the socket gives up; a real-server test runs a 3 s route
  on a 3 s client and gets the server's error. BigQuery waits against one wall-time
  deadline across the query call, the polling and the results, and `max_poll_attempts` is
  removed.
- **Proposed row (RFC 0028):** `ASSUMED` — on ClickHouse and BigQuery a query's own timeout
  replaces the client's for that query. A ClickHouse route may not exceed its client's
  timeout, refused at wiring; a BigQuery wait is a wall-time deadline. Ingest keeps the
  client's timeout.

## D-192 — The timeout lives on each query config, under the name `timeout`

- **Touches:** RFC 0028 §6.1 and decision 6a.
- **RFC said:** "a route-level default timeout on each engine's query config".
- **Found:** an analytics route is an `AnalyticsSpec` with several named queries, and the
  "query config" is the per-query type (`PostgresQueryConfig`, `ClickHouseQueryConfig`, …).
  "Route-level" and "query config" name different objects. §6.1 says the fix "mirrors what
  BigQuery's read config already does for cost", and `maximum_bytes_billed` sits on
  `BigQueryQueryConfig`, per query.
- **Because:** a dashboard route often has one heavy query among light ones. A per-query
  bound lets the heavy one say ten minutes without loosening its siblings, and that is the
  registered statement a reviewer reads.
- **Class:** `spec-gap`. The RFC wrote at an altitude where the two readings coincide.
- **Consequence:** each `*QueryConfig` gains `timeout: timedelta`, named after the option
  key it caps. There is no route-wide default above it: a second knob would add a precedence
  rule and no bound. `PostgresProcedureConfig` keeps its existing name, `statement_timeout`.
- **Proposed row (RFC 0028):** `ASSUMED` — a registered analytics query's timeout is a
  `timeout` field on that query's config; a per-call option is clamped to it.

## D-193 — The default is 60 seconds for every registered read and in-transaction procedure

- **Touches:** RFC 0028 §6.1 ("the value is chosen generously") and §3's sketch
  (`max_execution_time: timedelta = timedelta(seconds=60)` for ClickHouse procedures).
- **Found:** 60 s is what the ClickHouse and BigQuery clients already applied (D-191), so no
  warehouse deployment on default settings is newly bounded. It is twelve times the 5 s the
  dynamic-read plane ships for runtime-authored statements, and the value §3 sketched for
  procedures. erp-backend's seven reads are bulk replay inputs run by workers; their
  durations could not be measured from here. No consumer registers a procedure route.
- **Because:** one number across planes is easier to review than four. A longer default
  would bound little that 60 s does not: a statement that needs more should say so in its
  config.
- **Class:** `spec-gap`. The RFC left the value open.
- **Consequence:** Postgres and DuckDB reads, and Postgres procedures that run in a
  transaction, that ran longer than 60 s now fail as `infrastructure` until their config
  sets a longer timeout. An autocommit procedure keeps no route bound (D-196). The changelog
  marks it a behaviour change, and the procedure entry `(**Breaking**)`, since `None` is now
  refused on a route in a transaction (D-197). On DuckDB the client starts the deadline before a read waits for a free
  executor slot, so on a saturated client a read now fails with `duckdb_query_timeout`
  "waiting for a slot" instead of queueing without end. That is kept: a production bound
  should cover queueing. The DuckDB page and the changelog say so.
- **Proposed row (RFC 0028):** `ASSUMED` — a registered read query, or a procedure route that
  runs in a transaction, that sets no timeout is bounded at 60 s.

## D-194 — On Postgres a route's timeout only lowers the bound in force

- **Touches:** RFC 0028 §6.1 ("the per-call option clamps *down*, never up"). The RFC says
  nothing about bounds set outside the route.
- **Found:** two `statement_timeout` bounds can already be in force when an analytics query
  or a procedure runs. `PostgresConfig.statement_timeout` is set on every pool connection.
  The invocation-deadline backstop (`push_invocation_deadline`, on by default) is set on the
  root transaction, tighten-only against the pool's (`_statement_timeout_ms` in
  [`txmanager.py`](../src/forze_postgres/adapters/txmanager.py)). A plain
  `SET LOCAL statement_timeout = <route>`, which is what the per-call path issued, raises
  whichever of them is lower. With a default on every read it would do so on every read.
- **Because:** the RFC's rule (a caller cannot lift a ceiling) applies equally to the
  operator's ceiling and the deadline's, and the route is the caller there.
- **Class:** `spec-gap`. The client's own doctrine was readable before any code.
- **Consequence:** the bound is one statement,
  `set_config('statement_timeout', LEAST(<route>, current or none), true)`, where a current
  `0` counts as no bound. Two integration cases pin it: a caller's `SET LOCAL
  statement_timeout = 300` and a pool cap of 300 ms each stop a read whose route allows 60 s.
  A per-call timeout no longer raises a tighter caller bound either; before this unit it
  did.
- **Proposed row (RFC 0028):** `ASSUMED` — on Postgres a route's timeout only lowers the
  `statement_timeout` already in force, whether the pool or an invocation deadline set it.

## D-195 — What the bound costs a Postgres read, measured, and how it was cut

- **Touches:** RFC 0028 §6.1 ("the fix is small and additive").
- **Found:** `SET LOCAL` needs a transaction. A read used to run bare unless it had a
  per-call timeout or a `query_schema`. With the bound on every read, the first commit of
  this unit sent four exchanges at the root (`BEGIN`, the bound, the query, `COMMIT`) where
  one had been. Inside a caller transaction it sent six (`SAVEPOINT`, capture, the bound, the
  query, restore, `RELEASE`), seven with a `query_schema`; an in-transaction procedure paid
  the same capture and restore. Measured against the test container (median of 600 reads):
  a root read went from 185 µs to 414 µs, one in a caller transaction from 360 µs to 842 µs.
- **Because:** Postgres has no per-statement timeout. A session-level `SET` on a pinned
  connection is the only other form, and it outlives a cancelled statement on a pooled
  connection.
- **Class:** `spec-gap`.
- **Consequence:** two cuts, the server-side bound kept. At the root,
  `PostgresClient.fetch_all_scoped` sends the bound and the query in one psycopg pipeline on
  an autocommit connection: statements before the pipeline's one Sync share an implicit
  transaction, so the transaction-local bound applies to the query and ends with it. That is
  one round trip. In a transaction, one statement captures the caller's values and sets the
  new ones (a materialized CTE read before the projection that sets), so a read or a
  procedure there costs five exchanges whatever it sets. Measured locally the pipeline barely
  pays (about 440 µs against about 510 µs for the four exchanges): pipeline mode's fixed cost
  is close to the round trips it saves on a local socket. Through a proxy adding 1 ms per
  round trip it does: a root read took 5.1 ms bare, 6.6 ms bounded in the pipeline and
  12.9 ms bounded in four exchanges; a read in a caller transaction 13.2 ms bare and 23.3 ms
  bounded. The machine was shared, so read these as ratios. Without libpq pipeline support
  the client falls back to the four exchanges. psycopg drains a connection only while it is
  `ACTIVE`, so a cancel inside the pipeline can leave pipeline state behind: the client
  closes that connection rather than return it to the pool. A server error, a
  `statement_timeout` among them, is synced and rolled back by the pipeline's exit; the
  connection goes back to the pool when it came out of pipeline mode idle, and is
  closed otherwise, so an ordinary failed read costs no reconnect. Integration tests force
  the fallback, check that a SQL error and a fired `statement_timeout` leave the same
  connection in the pool, and that a cancel replaces it.
- **Proposed row (RFC 0028):** `ASSUMED` — a bounded Postgres read at the root costs one
  round trip (a pipeline), and in a transaction five exchanges. Pipelining the savepoint
  case too waits until a consumer measures what those exchanges cost it.

## D-196 — An autocommit procedure keeps no route timeout

- **Touches:** RFC 0028 §6, first bullet: "a mandatory positive timeout … on every engine
  that can enforce one; engines that cannot … say so in the capability".
- **Found:** `PostgresProcedureConfig(in_transaction=False)` exists for statements that
  cannot run in a transaction (`REFRESH MATERIALIZED VIEW CONCURRENTLY`) or that control
  their own transactions, and the config refuses a `statement_timeout` there
  (`procedures_autocommit_timeout`): `SET LOCAL` needs a transaction. A bound from the client
  side was built twice and withdrawn twice (see the review findings): an `asyncio.timeout`
  whose psycopg cancel drains without a bound, then a second, pinned connection with a
  bounded drain that closes the connection on a failed cancel.
- **Because:** a client-side bound on this path needs a second connection, and that changes
  what the statement is. It no longer sees or joins the caller's transaction, it can block
  on the caller's own locks, and it doubles pool use, all to stop a statement whose author
  chose to manage its transaction. A server-side bound for such a route belongs to the
  role's or the database's `statement_timeout`, which needs no connection of its own.
- **Class:** `spec-gap`. The RFC asked for a timeout "on every engine that can enforce one"
  without separating the paths of one engine.
- **Consequence:** the autocommit path is main's again. The 60 s default applies to routes
  that run in a transaction; an autocommit route defaults to no `statement_timeout` and
  refuses one. The procedures page says to bound it with `ALTER ROLE … SET
  statement_timeout` or the database's setting.
- **Proposed row (RFC 0028):** `ASSUMED` — an autocommit procedure route carries no route
  timeout; the role's or the database's `statement_timeout` bounds it, and a client-side
  bound waits for a later phase that can bound it without a second connection.

## D-197 — Refusals, codes, and what each engine can hold

- **Touches:** RFC 0028 §7 item 7 ("non-positive timeout fails") and RFC 0015 §3.2.
- **Found:** a configured timeout was not checked anywhere, and a procedure's could be
  `None`. The ClickHouse and BigQuery clients send whole seconds, `max(1, int(seconds))`:
  a fraction is cut down, which tightens, but anything under 1 s becomes 1 s, which loosens.
  The Postgres adapter rounded a per-call timeout the same way before this unit. Found in
  review: Postgres holds `statement_timeout` as an `int` of milliseconds, so a timeout above
  `INT_MAX` ms (about 24.8 days) passed validation and then failed every read at
  `set_config`.
- **Class:** `spec-gap`.
- **Consequence:** a timeout the engine cannot enforce as written is refused, never rounded.
  It must be a whole number of the engine's unit: milliseconds on Postgres, up to `INT_MAX`
  ms; seconds on ClickHouse and BigQuery; any positive value on DuckDB. A configured one
  fails at construction (`analytics_timeout_invalid` on the four query configs,
  `procedures_timeout_invalid` on the procedure config, both `configuration`); a per-call
  one is refused as `validation` `analytics_option_invalid`, the analytics twin of
  `dynamic_read_option_invalid`. `timeout_seconds` in
  `forze.application.integrations.analytics` is replaced by `route_timeout`; nothing outside
  the Postgres adapter used it. In `forze_postgres.kernel.client`, `scoped_local_settings`
  replaces `restore_local_settings_on_exit`, which only these two adapters used.
- **Proposed row (RFC 0028):** `ASSUMED` — a timeout that is not a whole number of the
  engine's unit, or is beyond what it can hold, fails at wiring with the plane's
  `*_timeout_invalid` code, or as a `validation` refusal per call. Nothing is rounded.

## D-198 — BigQuery's timeout bounds the client's wait, not the job

- **Touches:** RFC 0028 §2 (BigQuery: "⚠️ job-level timeout, not statement-level") and §6.1.
- **Found:** the route's timeout reaches the client's existing per-call path, which bounds
  the `jobs.query` HTTP call and the polling after it. When polling runs out the client
  raises `internal` ("BigQuery job polling timed out.") and does not cancel the job, which
  keeps running and billing. The request builder takes a `timeout_ms` (how long `jobs.query`
  waits) that the client never passes.
- **Because:** stopping the job server-side means `jobs.cancel` on expiry or a job timeout
  in the request, neither verifiable here: no BigQuery consumer, and no test server that
  models job time.
- **Class:** `discovery`.
- **Consequence:** the BigQuery config docstring and integration page say the bound is the
  client's wait and point at `maximum_bytes_billed` for cost. BigQuery has no real-server
  timeout test in this unit; the unit battery proves the value reaches the client.
- **Proposed row (RFC 0028):** `OPEN` — W2 decides whether a BigQuery route timeout cancels
  the job and maps to `infrastructure`; until then it bounds only the client's wait.

## D-199 — A timeout is `infrastructure` on every engine but BigQuery, under different codes

- **Touches:** RFC 0028 §7 item 5 ("maps to the shared taxonomy").
- **Found:** on a real server, Postgres maps SQLSTATE `57014` to `infrastructure` with no
  code, and ClickHouse's `TIMEOUT_EXCEEDED` (code 159) arrives as `infrastructure`
  `core.infrastructure`, "An error occurred during ClickHouse operation
  clickhouse.run_query". DuckDB raises `infrastructure` `duckdb_query_timeout`. BigQuery's
  polling timeout is `internal` (D-198). The kind agrees on three engines; nothing lets a
  caller tell a timeout from another infrastructure failure on two of them.
- **Class:** `discovery`.
- **Consequence:** no mapping changed. The tests pin the kind, and on ClickHouse the server
  error in the cause chain.
- **Proposed row (RFC 0028):** `OPEN` — whether a route timeout gets one code on every
  engine, decided with W1's battery item 5.

## Review findings — 2026-11-03

Review of the unit's first commit, before it was published.

| # | Severity | Finding | Status |
|---|---|---|---|
| R-1 | Bug | ClickHouse's HTTP read timeout is fixed per client at `ClickHouseConfig.timeout`, so a longer route was cut at the socket before `max_execution_time` | Fixed (D-191): the deps module makes the transport wait the longest route plus 5 s, or refuses a client already running shorter; a 6 s route on a 2 s client is tested on a real server |
| R-2 | Bug | Found while fixing R-1: BigQuery's `max_poll_attempts` stopped polling at about 60 s whatever the route allowed | Fixed (D-191): the deps module raises the poll budget; tested |
| R-3 | Bug | The autocommit cancel's drain had no bound and kept the pooled connection; a drain error replaced the timeout's mapping | Fixed (D-196): bounded by `CANCEL_GRACE`, the connection closed when the cancel does not land or the drain fails, the mapping kept; the failed-cancel path is tested with a stub |
| R-4 | Cost | A root read went from 1 to 4 exchanges, and from 1 to 6 inside a caller transaction | Measured and cut (D-195): one round trip at the root, five exchanges in a transaction |
| R-5 | Bug | A Postgres timeout above `INT_MAX` ms passed validation and failed every read | Fixed (D-197): refused at construction; tested |
| R-6 | Bug | ClickHouse and BigQuery rounded a sub-second timeout up to 1 s, loosening the ceiling | Fixed (D-197): refused at construction and per call; tested |
| R-7 | Docs | The changelog left out the removal of `timeout_seconds` and that the route timeout replaces the warehouse clients' | Fixed: two entries added, the Postgres bound split into its own |
| R-8 | Docs | DuckDB now bounds the wait for an executor slot, undocumented | Kept and documented (D-193): the DuckDB page, the config docstring and the changelog |
| R-9 | Docs | The autocommit clock included the pool checkout without saying so | Fixed (D-196): the checkout now happens before the clock starts, and the error's docstring says the pool's acquire timeout bounds it |

## Review findings — 2026-11-03 (second round)

Review of the fix commit. It found 14 risks, most in machinery that commit added, so the
fixes simplify rather than patch. Superseded designs are kept here, since the entries above
now describe only what stands.

| # | Severity | Finding | Status |
|---|---|---|---|
| R-10 | Design | The autocommit bound, first an `asyncio.timeout` (whose psycopg cancel drains without a bound, R-3), then a pinned second connection with a bounded drain that closes on a failed cancel, changed what an autocommit statement is: it no longer saw or joined the caller's transaction, could wait on the caller's locks and doubled pool use | Superseded (D-196): reverted to main; an autocommit route refuses `statement_timeout`, and the role's or database's setting bounds it |
| R-11 | Bug | `cover_query_timeout` (R-1) mutated a client at wiring: it raced the client's own startup and silently missed tenant clients a routed client had already built | Superseded (D-191): no mutation. A route longer than its client's `ClickHouseConfig.timeout` is refused at wiring, or when it first resolves if the client is configured at startup; a routed client is checked against its tenant clients' config |
| R-12 | Bug | Raising `max_poll_attempts` (R-2) still counted polls, though each poll is an RPC of unknown length | Superseded (D-191): one wall-time deadline over the query call, polling and results; `max_poll_attempts` is removed; tested with a slow fake RPC |
| R-13 | Bug | ClickHouse and BigQuery truncated a fractional timeout, and refused only values under 1 s | Fixed (D-197): any timeout that is not whole seconds is refused, in config and per call |
| R-14 | Risk | An error or a cancel inside the Postgres pipeline could return a connection with pipeline state to the pool | Fixed (D-195): the connection is closed; tests force the fallback, an error and a cancel |
| R-15 | Docs | The changelog did not say the Postgres bound is server-side, nor list every removed or newly required public symbol | Fixed: entries for `timeout_seconds`, `restore_local_settings_on_exit`, `max_poll_attempts`, `PostgresClientPort.fetch_all_scoped` and `ClickHouseClientPort.query_timeout_limit`; `tighten_local_statement_timeout` and `cover_query_timeout`, never released, are named in the commit footer |

## Review findings — 2026-11-03 (third round)

| # | Severity | Finding | Status |
|---|---|---|---|
| R-16 | Cost | R-14's fix closed the connection on every failure in the pipeline, so an ordinary SQL error or a fired `statement_timeout` forced the next read to reconnect | Fixed (D-195): only a cancel, or a connection not left idle and out of pipeline mode, is closed; tests pin both |

## Decision-row outcomes — 2026-11-04 (RFC 0028)

The maintainer accepted D-190 to D-197 as proposed, now RFC 0028 §9 rows 9 to 16, each
`assumed` in that table's State column. D-190 is `drift` from §8's phase order, accepted as a
departure from it: §8 stands as written, and row 9 overrides it. D-198 and D-199 stay `OPEN`
by decision, since W1 and W2 are parked: W2 decides whether a BigQuery route timeout cancels
the job, and W1's battery item 5 whether a route timeout gets one code on every engine. The
RFC tracks neither question, so neither gets a row.

| RFC | Row | Outcome | Grade | Decision | From |
|---|---|---|---|---|---|
| 0028 | 9 | Accepted, **as a departure** | `ASSUMED` | W4, including §6.1, ships ahead of W1 as its own phase; W1–W3 wait for a ClickHouse or BigQuery consumer | D-190 (drift) |
| 0028 | 10 | Accepted | `ASSUMED` | On ClickHouse and BigQuery a query's own timeout replaces the client's; a ClickHouse route may not exceed its client's timeout, and a BigQuery wait is a wall-time deadline | D-191 |
| 0028 | 11 | Accepted | `ASSUMED` | A registered analytics query's timeout is a `timeout` field on its config; a per-call option is clamped to it | D-192 |
| 0028 | 12 | Accepted | `ASSUMED` | A registered read, or a procedure route in a transaction, that sets no timeout is bounded at 60 s | D-193 |
| 0028 | 13 | Accepted | `ASSUMED` | On Postgres a route's timeout only lowers the `statement_timeout` already in force | D-194 |
| 0028 | 14 | Accepted | `ASSUMED` | A bounded Postgres read costs one round trip at the root and five exchanges in a transaction | D-195 |
| 0028 | 15 | Accepted | `ASSUMED` | An autocommit procedure route carries no route timeout; the role's or the database's `statement_timeout` bounds it | D-196 |
| 0028 | 16 | Accepted | `ASSUMED` | A timeout that is not a whole number of the engine's unit, or beyond what it can hold, is refused; nothing is rounded | D-197 |

---

# Unit 19 · RFC 0083 P1 — one scrape for every worker of a pre-fork server

Branch `feat/multi-worker-metrics-p1`. RFC 0083 P1 per §12: W1 (the writer step), W2 (the
union route), W3 (the age gauge) and `worker_metrics_reader()`, the §6 tests, and the §7 docs
for the snapshot mode. No P2 (collector recipe) and no P3 (Redis store). Measured against the
decision table as the maintainer settled it on 2026-11-05, where rows 4 to 10 are `LOCKED`,
and against §5.2 and §6 as the review of the RFC's PR amended them (the shared render future,
and no file until a render names the worker).
Rows 1 to 18 hold as written, as the second #840 review round amended rows 11, 12, 14, 16 and
17 and §5.2 to §5.4 (`2df244dba`, `668c2e697`, `ec8c2a4d6`): every sample line checked, the
directory held open after one `fstat` check, freshness on the monotonic clock, the render
gate held per reader, and `bootstrap_telemetry` in the per-worker build. Nothing here
conflicts with a `LOCKED` row. The dev-group floor
of `opentelemetry-exporter-prometheus` moves to 0.66b0 so the tests can build the reader row 8
names. `uv.lock`'s specifier line follows, with no change to what it resolves.

**Drift count: 0.** Nine entries, D-210 to D-218: five `discovery`, four `spec-gap`.

**Where each item lives.** `MetricsSnapshots`, `worker_metrics_reader`, the writer, the union and
the `SNAPSHOT_AGE_GAUGE` constant are in
[`routes/_snapshots.py`](../src/forze_fastapi/routes/_snapshots.py). `MetricsSnapshots` and
`worker_metrics_reader` are exported from `forze_fastapi.routes`. The constant is not exported;
it stays in the private module, where the catalog parity test finds it.
`attach_metrics_route(..., snapshots=)` is in
[`routes/health.py`](../src/forze_fastapi/routes/health.py). The reader check that route always
ran moved into `_snapshots.py` (`_prometheus_renderer`), unchanged, behind the `render_gate`
that the writer and the route share. The tests are `tests/unit/test_forze_fastapi/test_metrics_snapshots.py` (unit) and
`test_metrics_snapshot_workers.py` (real `uvicorn --workers` processes, after
`test_serve_workers.py`).

## D-210 — The route answers 503 when every fresh snapshot is withheld, too

- **Touches:** row 16 and row 13.
- **RFC said:** `503` "with no fresh snapshot at all"; otherwise `200` with whatever is fresh.
  Row 13 withholds two snapshots that claim one instance id.
- **Found:** a group whose only fresh snapshots are withheld, which is every worker under
  gunicorn `--preload` with `bootstrap_telemetry` at import, has fresh snapshots and serves
  none of them. Read literally, row 16 answers `200` with an empty body, so `up == 1` hides a
  group that exports nothing.
- **Class:** `spec-gap`.
- **Consequence:** `503` whenever no snapshot is left after withholding: none fresh, or every
  fresh one withheld. A worker whose renders name no instance yet writes no file (amended §5.2),
  so a group that has recorded nothing answers `503` too. The real-worker test runs two workers
  on one forced id and asserts `503` on every scrape.
- **Proposed row (RFC 0083):** `ASSUMED`. The route answers `503` when no snapshot is left to
  serve after row 13 withholds shared ids, and `200` otherwise.

## D-211 — The file token is derived from the process, not minted per writer

- **Touches:** row 12 (`<pid>-<token>.prom`) and §5.2 ("a random hex string minted once per
  writer").
- **RFC said:** a random token minted once per writer.
- **Found:** `runtime_lifespan(build=...)` may build a second runtime in the same process after
  tearing the first down, and that runtime builds a new writer. With a fresh token, the first
  writer's final snapshot (row 6 keeps it until `ttl`) and the second writer's both claim the
  process's instance id. Row 13 then withholds both for up to `ttl`.
- **Class:** `discovery`.
- **Consequence:** the token is the first 32 hex digits of the SHA-256 of
  `forze.base.primitives.instance_id()`. That value is stable for the life of a process and
  new in every fork, so a rebuilt writer overwrites its own file. A unit test runs two scopes in
  one process and finds one file.
- **Proposed row (RFC 0083):** `ASSUMED`. The snapshot file's token is derived from the
  process's `instance_id()`, so every writer in one process writes the same file.

## D-212 — The final render's budget is one interval, and the loop's stop usually spends it first

- **Touches:** amended §5.2 ("if waiting would pass the shutdown budget, the final render is
  skipped") and row 6.
- **RFC said:** the writer owns one render future, shared by its ticks and the final render. A
  tick cancelled at shutdown is waited for, within a shutdown budget the RFC does not size.
- **Found:**
  - A tick is cancelled at shutdown only by the loop's own stop. `periodic_lifecycle_step`
    gives a tick up to 5 s (`DEFAULT_STOP_GRACE_SECONDS`) to finish before it cancels the
    loop.
  - The runtime's `stop_all` does not cancel the loop. It cancels the `stop()` call at its
    deadline, and the step's own shutdown hook then waits for the tick again.
  - So with a render under 5 s, the final render follows a finished tick. The shared future
    engages only for a render over 5 s.
  - Each shutdown hook is bounded by `shutdown_step_timeout` (10 s by default). A wedged render
    can therefore spend 5 s in the loop's stop, then up to one interval waiting. Past those
    10 s the runtime abandons the hook, with its own log line.
- **Class:** `discovery`.
- **Consequence:** the final render's budget is one `interval`, counted from when the loop has
  stopped. The wait on an unfinished render and the final render both come out of it. Past it,
  the final render is skipped and the last snapshot stands, with a warning. Either way no
  second render starts beside the first. The unit test cancels a tick mid-render at the writer
  and checks both outcomes. Under sabotage (no shared future, no wait) both cases fail with two
  renders at once.
- **Proposed row (RFC 0083):** `ASSUMED`. The final render's budget is one `interval`. The
  maintainer may prefer a smaller fixed bound, so that a wedged render skips the final render
  itself instead of meeting the runtime's step timeout.

## D-213 — `MetricsSnapshots.union()` is public

- **Touches:** row 10 (the API's shape).
- **RFC said:** `MetricsSnapshots(directory, interval, ttl, max_snapshot_bytes)` with
  `writer_step(reader)`, and `attach_metrics_route(..., snapshots=)`.
- **Found:** the route needs the union, and §8 names a stdlib listener serving it as a likely
  follow-up. A load test also wants it without HTTP.
- **Class:** `spec-gap`.
- **Consequence:** `union() -> tuple[int, bytes]` is public and blocking. It returns the status
  and the body the route serves, and the route runs it in a thread. `writer_step` also takes
  `step_id=` (default `"metrics_snapshot_writer"`), like the other step factories.
- **Proposed row (RFC 0083):** `ASSUMED`. `MetricsSnapshots.union()` is public: blocking,
  returning `(status, body)` exactly as the route answers.

## D-214 — `/dev/shm/<dir>`, not a default tmpfs mount

- **Touches:** §7 ("the §5.2 wiring and a tmpfs mount") and row 12 (a directory group- or
  world-writable is refused).
- **RFC said:** recommend a tmpfs mount private to the container.
- **Found:** Docker's `tmpfs:` mount defaults to mode `1777`, so the writer refuses the mount
  point itself. `/dev/shm` is a per-container tmpfs, also `1777`, but the writer creates a
  subdirectory of it as `0700`, owned by the app's user, with no compose change.
- **Class:** `discovery`.
- **Consequence:** the docs use `Path("/dev/shm/forze-metrics")`. They say a directory any
  other user can write into is refused, and that the directory serves one group.
- **Proposed row (RFC 0083):** none.

## D-215 — Measured: the render is the writer's cost; the union of four takes about 7–10 ms

- **Touches:** §5.5 (writer and scrape cost) and §9 ("measured again in P1").
- **RFC said:** render 24 to 36 ms, merge of four 2.3 ms, both for 200 operation label sets.
- **Found:** through the built writer, on the same 200 label sets and the same versions
  (exporter 0.66b1, `prometheus_client` 0.26.0) under Python 3.14, on a shared machine:
  - one write took a median of 54 ms in one run and 88 ms in another;
  - `generate_latest` was 98% of it under cProfile, and the label check, encode, write and
    sweep the rest;
  - the snapshot was 0.96 MB;
  - `union()` over four such snapshots took a median of 7 to 10 ms, with the file reads and
    header parse, and returned 3.5 MB.
- **Class:** `discovery`.
- **Consequence:** the writer adds nothing material beyond the render it replaces. At the 10 s
  default, one render costs about 0.5 to 0.9% of a core per worker. The RFC's render numbers
  came from a quieter run, and §9's risk stands as written.
- **Proposed row (RFC 0083):** none.

## D-216 — A malformed block costs only that family

- **Touches:** §5.3 steps 1, 2 and 4 (list and read, parse each header, split at line-start
  `# HELP`).
- **RFC said:** a malformed header skips the file. It said nothing of a malformed family, of
  the order of reading header and body, or of concurrent scrapes.
- **Found:** P1 skipped a whole snapshot for one malformed family. A `# TYPE` line, or any
  comment line, without a `# HELP` above it was folded into the family before it, so another
  family's samples were served under the wrong `TYPE`. The route also read and decoded up to
  `max_snapshot_bytes` before it knew the snapshot's age. Each concurrent scrape ran its own
  pass over the directory.
- **Class:** `spec-gap`.
- **Consequence:**
  - A block is malformed when its `# TYPE` line does not follow its `# HELP`, when a comment
    line sits among its samples, or when it is text before the first `# HELP`. Only that
    block is dropped, logged once, by the route and by the writer alike.
  - The route reads the header line first, so a stale or foreign file costs one short read.
  - Concurrent scrapes share one in-flight read. That is not the render gate: row 5 still
    holds, and the snapshot route renders nothing.
- **Proposed row (RFC 0083):** none.

## D-217 — The route opens the directory itself when its process has no writer yet

- **Touches:** amended §5.2 step 1 (the route "reaches the descriptor through the shared
  `MetricsSnapshots` value").
- **RFC said:** the writer opens and checks the directory, and the route uses that descriptor.
- **Found:** a process can serve the route before its writer's startup has run, or with no
  writer step in its plan at all. Every unit test of the union is such a process. The RFC
  leaves open what such a route reads.
- **Class:** `spec-gap`.
- **Consequence:** `MetricsSnapshots` holds one descriptor per process. Whichever comes first,
  the writer's startup (which creates the directory) or the route's first scrape (which does
  not), opens it and runs the same `O_DIRECTORY | O_NOFOLLOW` open and `fstat` checks. Either
  one then reuses it for the life of the process, and the path is never resolved again. A
  route whose directory is missing or unsafe answers `503` and logs the reason once. It tries
  again on the next scrape, since nothing was held.
- **Proposed row (RFC 0083):** `ASSUMED`. One descriptor per process, opened and checked by
  whichever of the writer and the route comes first. A route that cannot open it answers
  `503`.

## D-218 — The clocks are read through forze's time seam

- **Touches:** amended §5.2 ("Freshness": `time.time()` and
  `time.clock_gettime(time.CLOCK_MONOTONIC)`).
- **RFC said:** read the two clocks directly.
- **Found:** `tests/unit/test_determinism_guard.py` refuses raw clock calls in `src/`, outside
  the time seam.
- **Class:** `discovery`.
- **Consequence:** `written_at` comes from `utcnow()` and `mono` from `monotonic()` in
  `forze.base.primitives`. By default these are `datetime.now(UTC)` and `time.monotonic()`,
  and `time.monotonic()` is `CLOCK_MONOTONIC` on Linux. A bound time source therefore controls
  both, which is how the wall-clock step tests inject their clocks.
- **Proposed row (RFC 0083):** none.

## Review findings — 2026-11-05

Fresh-eyes review of `f6602e68b`, before it was published. Every behaviour fix below has a test
that fails on `f6602e68b`. Eight such tests ran against that commit and all eight failed.

| # | Severity | Finding | Status |
|---|---|---|---|
| R-1 | Bug | A FIFO named like a snapshot blocked `os.open` and pinned a thread per scrape | Fixed: opened `O_NONBLOCK`, and the `S_ISREG` check is kept; a FIFO test |
| R-2 | Security | The directory check ran once on the leaf; a parent writable by others without the sticky bit let the directory be swapped after boot | Fixed as #840 decided: the directory is opened once, with `O_DIRECTORY` and `O_NOFOLLOW`, checked with `fstat`, and every write, sweep and read goes through that descriptor; the route skips files the effective uid does not own (D-217). Tests swap the directory for a symlink after startup, and read a foreign-owned file |
| R-3 | Cost | A snapshot was read and decoded up to 16 MiB before its age was known, and every concurrent scrape ran its own full read | Fixed (D-216): the header line is read first, and concurrent scrapes share one in-flight read; tests for a stale file with an undecodable body and for ten concurrent scrapes making one read |
| R-4 | Bug | A `# TYPE` or other comment line without `# HELP` folded into the previous family | Fixed (D-216): that family is dropped and logged once; a test |
| R-5 | Bug | The instance check read each family's first sample only | Fixed as amended row 11 says: every line, one value across the render; tests with an unlabelled and a foreign line, and with a data point attribute naming another instance |
| R-6 | Bug | With every family dropped, a header-only snapshot still showed an age for a worker with no series | Fixed: nothing is written when nothing is kept; a test |
| R-7 | Design | Ages and the ttl use the wall clock | Fixed as #840 decided (amended row 14): the header carries `mono`, a snapshot is fresh only while both its monotonic and wall-clock ages lie in `[0, ttl]`, and the age gauge shows the monotonic age, unclamped (D-218). Tests step the wall clock both ways and replay a pre-reboot `mono` |
| R-8 | Flake | The worker test's `sum(...) == 60` depended on timing | Fixed: it polls until it holds, within 10 s. The `free_port` race stays as in `test_serve_workers.py`, the precedent, which accepts it |
| R-9 | Quality | `SNAPSHOT_AGE_GAUGE` was unused and whitelisted | Fixed: the rendered family name derives from it, and the whitelist entry is gone |
| R-10 | Noise | A persistent tick failure logged CRITICAL with a traceback every interval | Fixed: an oversized snapshot and an `OSError` are logged once per cause, forgotten after the next successful write; a test |

The #840 amendments also brought, each with a test: the render gate moved from the plain route
to the reader (a plain route scraped during a slow tick joins the tick's render); a snapshot
family named `forze_metrics_snapshot_age_seconds` is dropped from the merge with a warning; the
sweep judges a dead pid's snapshot by its header and deletes a dead pid's temp file at once; and
the docs and the worker test's app factory call `bootstrap_telemetry` in the per-worker build.

## Review findings — 2026-11-05 (second round)

The PR review of `89aa00950`. Each fix has a test that failed on the commit before it.

| # | Severity | Finding | Status |
|---|---|---|---|
| R-11 | Bug | `_instance_of` split samples with `splitlines()`, which also breaks at CR, NEL and U+2028 that the text format leaves raw in a label value | Fixed (`a88459028`): LF only |
| R-12 | Bug | An `OSError` from `fstat` or a read escaped the union and failed the whole scrape | Fixed (`72b1b9958`): that file is skipped, logged once |
| R-13 | Bug | The union read the clocks before listing; a snapshot replaced after that reading looked negative-aged | Fixed (`021792f52`): each snapshot is aged against clocks read after its own header |
| R-14 | Bug | A pid no process can have made `os.kill` raise `OverflowError` in the sweep, refusing the writer's startup | Fixed (`a6aa3f3f2`): such a pid counts as gone |
| R-15 | Bug | Header clocks rounded up could read as a negative age | Fixed in `0919ff874` (truncated to the millisecond) |
| R-16 | Design | A blocked observable callback holds the worker's exit: the final render's budget bounds the hook, not its thread | Documented (`b599affeb`); daemon render threads not adopted, since renders share one gate with the plain route |
| R-17 | Docs | The unit said `SNAPSHOT_AGE_GAUGE` is exported from `forze_fastapi.routes` | Fixed (`cdd9641a0`) |
| R-18 | Test | The tick-failure test relied on file modes, which root bypasses | Fixed (`93ff3a99e`): the refused create is injected |
| R-19 | Bug | A snapshot naming no instance was served without its worker's age sample (row 2) | Fixed (`40277e568`): such a header reads as malformed |

The directory descriptor leak a reviewer named was already closed in `0919ff874`. Unbounded merged
responses were left as designed: a scrape holds at most one snapshot per fresh worker, each under
`max_snapshot_bytes` (§9). The final render now runs under one timeout (`1327fef5a`), and the
module's edge paths are covered (`db063a745`).

## Decision-row outcomes — 2026-11-05 (RFC 0083)

The maintainer accepted D-210, D-211, D-212, D-213 and D-217 as proposed. D-211, D-212, D-213
and D-217 are now RFC 0083 §11 rows 19 to 22, D-212 at one `interval` over a smaller fixed
bound. D-210 adds no row: row 16, as the second #840 review round amended it, already answers
`503` when every fresh snapshot is withheld. D-214, D-215, D-216 and D-218 proposed no row.

The maintainer also decided three points that change no row:
- Rows 5 to 7 stay `LOCKED` as written.
- Row 3 holds. `attach_metrics_route` without `snapshots` keeps today's code path, with its
  render gate held on the reader and shared with the writer, as the #840 amendments put it.
- A render that hangs at shutdown and so delays the worker's exit stays documented (R-16), and
  renders do not move to daemon threads. The unit records it as a review finding, not as a
  decision entry, so it gets no row.

| RFC | Row | Outcome | Grade | Decision | From |
|---|---|---|---|---|---|
| 0083 | 16 | Accepted, already in the row | `ASSUMED` | The route answers `503` when no snapshot is left after row 13 withholds shared ids, and `200` otherwise | D-210 |
| 0083 | 19 | Accepted | `ASSUMED` | The snapshot file's token derives from the process's `instance_id()`, so every writer in one process writes one file | D-211 |
| 0083 | 20 | Accepted, **at one `interval`** | `ASSUMED` | The final render's budget is one `interval` | D-212 |
| 0083 | 21 | Accepted | `ASSUMED` | `MetricsSnapshots.union()` is public: blocking, returning `(status, body)` as the route answers | D-213 |
| 0083 | 22 | Accepted | `ASSUMED` | One directory descriptor per process, opened by whichever of the writer and the route comes first; a route that cannot open it answers `503` | D-217 |

---

# Unit 20 · RFC 0084 P1 — the generic load core

Branch `feat/forze-load-p1`, cut from `main` at `a4572aece`. RFC 0084 P1 per §12: §5.2–§5.4,
§5.6 and §5.9–§5.11, the §6 unit tests, the §7 docs page and the changelog. RFC 0084 is not on
`main` yet; it is measured here as it stands on `docs/rfcs-0083-0084` at `59f75a59e`. Its
amendments up to there are built as written: 504s count in the stop rule (`5c62404f2`), the
in-flight cap is the 1 − 10⁻⁶ Poisson quantile and a refusal counts as a call (`9699757e4`),
no knee is confirmed by a saturated or misconfigured step, the open-model comparison discounts
`conflict` and `not_found` answers, `target` keeps scheme, host and port only, the meta line
records the mixes and `compare` warns when they differ (`9699757e4`–`59f75a59e`). Not built,
as §12 assigns them to later phases: operation references and `x-forze-kind` (P2), realtime
(P3), the soak (P4). Rows 1–15, 17–18, 20–29 and 31–33 hold as written or do not apply to P1;
row 16 is amended by D-220 and D-226, row 30 by D-219.

**Drift count: 4.** Fourteen entries, D-219 to D-232: four `drift` (D-221, D-222, D-223,
D-226), eight `spec-gap`, two `discovery`. The drifts depart from §5.2's sketch, §5.6's
wording, §6 and §7, not from a decision row. A review of the first commit found one bug and
fifteen risks; the PR's four review rounds found twenty more, and two were refuted. The
tables at the end record each and where it was fixed.

**Where each item lives.** Credentials in
[`forze_load/auth.py`](../src/forze_load/auth.py); the plan, `Call` and the write guard in
[`plan.py`](../src/forze_load/plan.py); outcome classes, step recorders and the knee in
[`stats.py`](../src/forze_load/stats.py); the two models, sign-in, the in-flight cap and the
client probe in [`engine.py`](../src/forze_load/engine.py); the run file and `compare` in
[`report.py`](../src/forze_load/report.py); the CLI group in
[`forze_cli/load.py`](../src/forze_cli/load.py). The only raw RNG and process-CPU calls are in
[`_seams.py`](../src/forze_load/_seams.py), which is the determinism guard's single allowlist
entry for the package; nothing under `src/forze_dst` imports `forze_load`.

`uv.lock` is unchanged, by the executing session's rules; `uv lock` adds `load` to the
package's `provides-extras`, pending the maintainer.

## D-219 — Saturation is judged on the event loop's thread CPU, and not at all in process

- **Touches:** row 30 (`ASSUMED`), §5.10.
- **RFC said:** client CPU is `time.process_time()` over wall time per step; saturated at
  ≥ 0.85 cores.
- **Found:** an app served by another thread of the same process (the integration test)
  adds its CPU to `process_time`, so a light client next to a busy server reads as saturated.
  One event loop runs Python on one core, so the loop thread's CPU is what saturates. An app
  served on the same loop through `run(..., transport=...)` runs on that very thread, so not
  even the thread's CPU belongs to the client then.
- **Built:** `loop_cpu` from `time.thread_time()` drives the flag; `process_cpu` is reported
  beside it. With `transport=` the row says `loop_cpu_judged: false` and saturation is judged
  on loop lag and late sends only.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** `ASSUMED` — a row's `client.saturated` reads the event loop's
  thread CPU (`time.thread_time()`), at ≥ 0.85 cores, except with an in-process transport,
  where the loop CPU is reported and not judged; process CPU is reported, not judged.

## D-220 — The open-model p99 test is confirmed and needs 100 answered calls

- **Touches:** row 16 (`ASSUMED`), §5.6.
- **RFC said:** an open-model knee is the first rate where p99 more than doubles, or where
  goodput falls more than 5 % below the offered rate less its `conflict` and `not_found`
  answers. Row 16 asks for the thresholds chosen to be logged.
- **Found:** below 100 samples a p99 is the maximum, and one slow answer doubles it; an
  unconfirmed doubling names a knee on noise.
- **Built:** the p99 test needs the next rate to double over the same previous rate, and both
  steps to have at least `KNEE_MIN_SAMPLES = 100` answered calls (rows carry `sampled`). The
  goodput test stands alone, as written. Thresholds: `KNEE_GAIN = 0.05`, doubling = 2.0.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** `ASSUMED` — the open-model p99 test is confirmed by the next
  rate and compares only steps with at least 100 answered calls.

## D-221 — The public API differs from §5.2's sketch

- **Touches:** §5.2, §5.4. No row fixes these shapes.
- **RFC said:** `Scenario.call(...)` and `Scenario.op(...)`, `LoadPlan(mixes=...)`,
  `closed_ramp(...)` / `open_ramp(...)`, and sign-in concurrency "default 4, settable".
- **Built:** `Scenario(name, send, writes=...)`, a mix on each `Principal`, profile classes
  `ClosedRamp` / `OpenRamp`, `LOGIN_CONCURRENCY = 4` as a constant, and credentials as
  `Auth` values whose `session()` opens one `AuthSession` per run. `run()` takes a
  `transport=` for tests.
- **Because:** a mix belongs to the principal it describes. `Scenario.op` is P2's, and a
  `Scenario.call` alias adds a second spelling. The profile classes are the values a function
  would return. A per-run session is what lets a plan run twice (R-4).
- **Class:** `drift`.
- **Proposed row (RFC 0084):** `ASSUMED` — P1's API is `LoadPlan`, `Principal(mix=...)`,
  `Scenario(name, send, writes=)`, `ClosedRamp`, `OpenRamp`, `Auth.session()` and
  `run(plan, profile, out=)`; P2 adds operation references beside `Scenario`.

## D-222 — No separate `load_ramp` recipe, and no `-m perf` knee-band test

- **Touches:** §6 ("Example").
- **RFC said:** an `examples/recipes/load_ramp/` app with a fixed bulkhead and armed latency,
  a test asserting the file's shape, and a `-m perf` twin asserting a plateau near
  limit ÷ latency.
- **Built:** `tests/integration/test_forze_load/` serves the existing mock-server recipe with
  uvicorn on a socket, in a thread, and drives it: a three-step ramp, writes on loopback, the
  guard refusing an unlisted host with zero requests reaching the server, and a CPU-bound
  client flagged saturated and never named the knee. The knee rule is tested on synthetic rows.
- **Because:** a plateau band asserted on shared CI runners is a flaky gate, and the recipe
  already exists and is test-backed.
- **Class:** `drift`.
- **Proposed row (RFC 0084):** `ASSUMED` — the kit's own tests assert behavior (rows, outcome
  classes, guards, flags) over a real socket and the knee on synthetic rows; no timing band.

## D-223 — The docs page is `testing/load-testing.md`

- **Touches:** §7.
- **RFC said:** `pages/docs/testing/load-and-soak.md`.
- **Built:** `pages/docs/testing/load-testing.md`. P1 has no soak, and a page named for one
  would promise it. P4 can rename the page when the soak lands.
- **Class:** `drift`.

## D-224 — `forze_load` is deferred (D4) in the skills census

- **Touches:** nothing in the RFC; `tools/skills_check/coverage.toml` requires a doctrine for
  every shipped package and extra.
- **Found:** D1 needs a worked example in the skills corpus. P1 has no forze-specific wiring
  to show beyond an HTTP client, so the example would teach httpx.
- **Built:** `load` in `extras.whole-package` and `forze_load` as D4, with the trigger "RFC
  0084 P2 lands, or a consumer app ports its harness onto `forze_load`".
- **Class:** `spec-gap`.

## D-225 — Exit codes, and a scenario that never suspends

- **Touches:** §5.2 (the CLI), §5.3.
- **Found, exit codes:** the RFC gives `forze load` no exit-code contract. Built: 0 on a
  finished run (a ramp that stopped on its stop rule included: a stop is a result, gated with
  `compare --fail-on`) or a report; 1 when `--fail-on` is crossed; 2 on a refusal (a refused
  plan, a missing credential, a sign-in that fails in transport or answers no JSON token, a
  refresh that fails after expiry, an unreadable run file, a bad `--fail-on`) or a usage error
  (fractional closed-model steps included, which `int()` would have truncated).
- **Found, scheduling:** a scenario that answers without suspending held the event loop in the
  closed model's worker loop, and the step timer never fired. The worker yields after every
  call (`asyncio.sleep(think_s)` even at 0), and the arrival loop yields when it is behind.
- **Class:** `discovery` (scheduling); the exit codes are a `spec-gap` folded in here.
- **Proposed row (RFC 0084):** `ASSUMED` — `forze load` exits 0 on a finished run, its stop
  included, 1 when `--fail-on` is crossed, and 2 on a refusal, an unreadable run file or a
  usage error.

## D-226 — The summary's note names what blocked the knee

- **Touches:** §5.6 ("the summary says 'no knee found below saturation' instead").
- **Built:** `note` names the cause and the step: `client saturated at {'workers': 8}`,
  `misconfigured at …`, `unconfirmed: the next step was client saturated at …`,
  `no goodput at …`, `one step, no comparison`, `last step, unconfirmed`, or
  `goodput rose at every step`. Zero goodput no longer reads as rising.
- **Because:** the step is what the reader needs to rerun below it, and saturation is one of
  several reasons a knee goes unnamed.
- **Class:** `drift`.

## D-227 — A scenario's URL cannot leave the target

- **Touches:** §5.11, row 9 (`LOCKED`). The guard checks the plan's `base_url`; the RFC is
  silent on the URL a scenario passes.
- **Found (review R-1):** `Call.request` handed its URL to httpx as is, so an absolute or
  `//host` URL (a pagination `next` link) went to another host with the principal's
  `Authorization` or `X-API-Key`, past the write guard.
- **Built:** a URL whose `urlsplit` has a scheme or a netloc is refused with
  `load_plan_invalid` before anything is sent, and the run stops.
- **Class:** `spec-gap`. Row 9's guard holds only if every request stays on the checked host.
- **Proposed row (RFC 0084):** `ASSUMED` — `Call.request` takes a path relative to the base
  URL and refuses a URL with a scheme or a host before sending.

## D-228 — Credentials have their own pool, and their time is not latency

- **Touches:** §5.2–§5.4 (logins are not measured), row 10 (`ASSUMED`).
- **Built:**
  - sign-in and refresh use a second client with its own pool, so a refresh never waits
    behind a full request pool;
  - a call resolves its headers before its latency clock counts, and the time is reported per
    step as `auth.total_s` and `auth.max_ms`;
  - a refresh that fails in transport or with a 5xx keeps the current token while it is valid
    and retries after 0.5 s, doubling to 30 s; after expiry the failure stops the run;
  - each run opens a fresh session: a plan reused across `asyncio.run` builds no lock on a dead
    loop and carries no token.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** `ASSUMED` — credentials resolve on their own connection pool,
  outside the latency clock, with refresh retried under backoff while the token is valid and
  one session per run.

## D-229 — A call counts in the step that sent it

- **Touches:** §5.3, §5.6.
- **Found (review R-5, R-6, R-9):** a call recorded into whichever step was current when it
  answered, rates divided by the nominal window, and transport failures fed the latency
  sketch with the time spent failing.
- **Built:** the step is bound when a call is sent; at the step's end new sends count nowhere
  until the next step opens, and the row waits up to the request timeout plus 1 s for the
  calls the step sent (`unfinished` counts any left). Rates divide by the measured window's
  real length. A transport failure is counted with no latency: percentiles cover answered
  calls (`sampled`).
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** `ASSUMED` — a call counts in the step that sent it, rates use
  the measured window, and latency percentiles cover answered calls only.

## D-230 — Poisson arrivals draw from their own stream

- **Touches:** §5.3.
- **Found (review R-7):** arrivals, scenario picks and `Call.rng` shared one RNG, so a
  scenario that drew more numbers moved every later arrival time.
- **Built:** `seeded_random(seed, stream)` seeds one RNG per stream with a string (SHA-512 in
  `random.seed`, stable across processes): `picks`, shared with `Call.rng`, and `arrivals`.
- **Class:** `discovery`.

## D-231 — The run's clients keep no cookie and refuse every other origin

- **Touches:** row 9 (`LOCKED`), D-227 and D-228. The write guard checks the base URL; the
  RFC is silent on cookies and on URLs built outside `Call.request`.
- **Found (PR #847 review):** both clients kept httpx's ordinary cookie jar, shared by every
  principal, so a session cookie one principal received was sent with the others' requests.
  `password_login`'s `login_path` and `refresh_path` went to httpx as given, so an absolute
  URL posted the password or refresh token to that host.
- **Built:** both clients keep a `CookieJar` whose policy accepts nothing; a cookie-mode
  credential returns its session as an explicit header. `login_path` and `refresh_path` are
  refused unless they are paths. A request hook on both clients refuses, before sending, any
  request whose origin differs from the plan's, which covers a scenario or a credential
  callable that builds an absolute URL itself, and a redirect.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** `ASSUMED` — the run's clients store no cookies and refuse any
  request off the plan's origin; credential routes are paths on the target.

## D-232 — An open-model shortfall is confirmed by the next rate too

- **Touches:** row 16 (`ASSUMED`), D-220.
- **Found (PR #847 review):** a rate whose goodput fell short of the offered rate was named a
  confirmed knee on its own, so one transient dip read as a capacity limit, while the p99 test
  (D-220) and the closed model required the next step to agree.
- **Built:** the shortfall test needs the next rate to fall short too; at the last rate the
  knee is reported unconfirmed.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** `ASSUMED` — both open-model knee tests, p99 doubling and the
  goodput shortfall, are confirmed only when the next rate repeats them (amends D-220's row).

## Review findings — 2026-11-05

Fresh-eyes review of `4c3f6dd8f`, with the #840 round's RFC amendments.

| # | Severity | Finding | Status |
|---|---|---|---|
| R-1 | Bug | An absolute or `//host` URL in `Call.request` left the target with the credential | Fixed (D-227); a test proves no request leaves and no credential is sent |
| R-2 | Risk | CLI: fractional closed steps truncated; a sign-in transport error or non-JSON body, and an unreadable run file, exited 1 | Fixed (D-225): each exits 2; a stop exits 0, documented |
| R-3 | Risk | Auth state (lock, tokens) lived on the plan, bound to the first loop and carried across runs; a refresh failure was retried on every request | Fixed (D-228): a session per run; backoff while valid, a stop after expiry |
| R-4 | Risk | Auth shared the request pool with no headroom, and its time counted as latency | Fixed (D-228) |
| R-5 | Risk | A call counted in the step it answered in | Fixed (D-229) |
| R-6 | Risk | Goodput and `duration_s` used the nominal window | Fixed (D-229) |
| R-7 | Risk | Poisson arrivals shared the picks' RNG | Fixed (D-230) |
| R-8 | Risk | With `transport=`, loop-thread CPU counted the app's CPU | Fixed (D-219): reported, not judged |
| R-9 | Risk | Transport failures fed the latency sketch | Fixed (D-229) |
| R-10 | Risk | Zero goodput read as rising; one step gave no note; the open p99 test was unconfirmed | Fixed (D-220, D-226) |
| R-11 | Risk | The integration test skipped green when uvicorn was missing | Fixed: imported directly, as are typer and httpx in the CLI test |
| R-12 | Risk | The determinism allowlist covered all of `engine.py`, with a wrong comment | Fixed: one entry for `_seams.py`, which holds the two raw calls |
| R-13 | RFC | In-flight cap as a Poisson quantile; a refusal is a call | Built as amended |
| R-14 | RFC | No knee confirmed by a saturated or misconfigured step; open comparison less expected answers | Built as amended |
| R-15 | RFC | `target` scheme://host:port only; mixes in meta; `compare` warns on weights or mixes | Built as amended |
| R-16 | RFC | Docs: `writes` is a declaration the kit trusts | Written on the docs page |

## Review findings — 2026-11-05 (PR #847)

Automated review of `c7e20bab9`. Findings raised by more than one reviewer are one row.

| # | Severity | Finding | Status |
|---|---|---|---|
| R-17 | Bug | A session cookie set for one principal was sent with every principal's requests | Fixed in `c9b4fce03` (D-231) |
| R-18 | Bug | `login_path` or `refresh_path` given as a URL sent the password or refresh token off the target | Fixed in `c9b4fce03` (D-231) |
| R-19 | Bug | A call still awaiting its credential when the step closed was lost from the row | Fixed in `d29fc286d` |
| R-20 | Bug | `compare` keyed steps as text (`rate=50` ≠ `rate=50.0`) and kept one row of a repeated step | Fixed in `4308c29a1` |
| R-21 | Bug | A run file with a non-numeric latency or key, or a plan that is not an object, crashed `compare` | Fixed in `50a891af7` |
| R-22 | Bug | `nan`/`inf` rates crashed the in-flight cap; a `nan` stop rate or `--fail-on` threshold disabled it | Fixed in `1447cb7b3` |
| R-23 | Bug | `--steps 1,,4` ran a different ramp from the one typed | Fixed in `81573ed96` |
| R-24 | Risk | An open-model shortfall was a confirmed knee without the next rate | Fixed in `b9e293ed0` (D-232) |
| R-25 | Bug | `access_expires_in: 0` read as 900 s | Fixed in `a87f7e393` |
| R-26 | Bug | An unloadable plan reference or an unparsable URL printed a traceback (exit 1) | Fixed in `278b9bc2b`, with the fixture cleanup and the census comment |
| R-27 | Design | Open-model arrivals continue while a step drains | Refuted: load is continuous across step boundaries in both models, and the next step's `warm_s` keeps the transition out of its numbers |

## Review findings — 2026-11-05 (PR #847, second round)

CodeRabbit's review of `345967512`.

| # | Severity | Finding | Status |
|---|---|---|---|
| R-28 | Bug | A plan module or factory that raised `CoreException` printed a traceback (exit 1) | Fixed in `599107f8e`: exit 2 |
| R-29 | Bug | An infinite or NaN `access_expires_in` was accepted; an infinite one never came due | Fixed in `9b8179e7d` |
| R-30 | Bug | `ClosedRamp(steps=[1.5])` ran two workers and reported 1.5 | Fixed in `b249092a3`: whole numbers only |
| R-31 | Bug | `http://localhost:bad` passed validation and failed later in httpx | Fixed in `615ce2097`: the port is read during validation |
| R-32 | Bug | NaN or Infinity in a run file's metrics made `--fail-on` comparisons false | Fixed in `a37e77bc3` |
| R-33 | Bug | A step with `"ms": {}` passed, so its latency thresholds could not fail | Fixed in `a37e77bc3`: p50, p95 and p99 are required, null allowed |
| R-34 | Docs | The review body's docstring-coverage pre-merge check | Refuted: every public class and function in `forze_load` has a docstring; the undocumented definitions are methods of private classes, local closures, and protocol methods documented on `Auth.session` and `AuthSession.headers`, and the repository's gates set no docstring threshold |

## Review findings — 2026-11-05 (PR #847, third round)

Greptile's review after the merge of `main`.

| # | Severity | Finding | Status |
|---|---|---|---|
| R-35 | Bug | The open-model search skipped the first rate, though a shortfall compares a step with its own offer | Fixed in `3db09c71e`: the search starts at the first rate; only the p99 test needs an earlier one |
| R-36 | Bug | `compare --fail-on` against a run with no step (cut short before its first) matched nothing and exited 0 | Fixed in `080f2b557`: refused as `load_compare_empty`, exit 2; a report-only compare warns that nothing was compared |
| R-37 | Test | Found while gating this round: the loop-CPU probe test busy-looped and failed when the scheduler took its time | Fixed in `de5fe7cb5`: driven by a fake clock |

## Review findings — 2026-11-05 (PR #847, fourth round)

CodeRabbit's re-review of `a844c8a1f`. Its body repeats the docstring-coverage check refuted at
R-34.

| # | Severity | Finding | Status |
|---|---|---|---|
| R-38 | Bug | `--fail-on ""` (an unset CI variable) compared with no gate and exited 0 | Fixed in `c660cf7b5`: only an absent option disables the gate; an empty one is refused, exit 2 |
| R-39 | Bug | A gated latency with a value in the base run and null in the head (no call answered) was skipped | Fixed in `02f552cd8`: reported as a failure |

## Decision-row outcomes — 2026-11-05 (RFC 0084)

The maintainer accepted D-219, D-220, D-225, D-227, D-228, D-229, D-231 and D-232 as proposed,
now RFC 0084 §11 rows 34 to 41. Rows 34 and 35 amend rows 30 and 16, and row 41, from D-232,
amends row 35. The four drifts are accepted as departures: D-221 from §5.2's API sketch, D-222
from §6's example and its timing band, D-223 from §7's page name, and D-226 from §5.6's
wording. Those sections stand as written. The maintainer accepted the drifts as departures
without rows, so D-221's and D-222's proposed rows are not added. D-224 and D-230 proposed no
row.

| RFC | Row | Outcome | Grade | Decision | From |
|---|---|---|---|---|---|
| 0084 | 34 | Accepted | `ASSUMED` | `client.saturated` reads the event loop's thread CPU at ≥ 0.85 cores; with an in-process transport it is reported, not judged | D-219 |
| 0084 | 35 | Accepted | `ASSUMED` | The open-model p99 test is confirmed by the next rate and needs 100 answered calls in each step | D-220 |
| 0084 | 36 | Accepted | `ASSUMED` | `forze load` exits 0 on a finished run, its stop included, 1 past `--fail-on`, and 2 on a refusal or a usage error | D-225 |
| 0084 | 37 | Accepted | `ASSUMED` | `Call.request` takes a path relative to the base URL and refuses a scheme or a host | D-227 |
| 0084 | 38 | Accepted | `ASSUMED` | Credentials resolve on their own pool, outside the latency clock, with refresh backoff while valid and one session per run | D-228 |
| 0084 | 39 | Accepted | `ASSUMED` | A call counts in the step that sent it; rates use the measured window; percentiles cover answered calls | D-229 |
| 0084 | 40 | Accepted | `ASSUMED` | The run's clients store no cookies and refuse any request off the plan's origin | D-231 |
| 0084 | 41 | Accepted, **amends row 35** | `ASSUMED` | Both open-model knee tests are confirmed only when the next rate repeats them | D-232 |

---

# Unit 21 · RFC 0084 P2 — operation references from OpenAPI

Branch `feat/load-op-scenarios`, cut from `main` at `6409668d2`. RFC 0084 P2 per §12:
`x-forze-kind` in `forze_fastapi` with its test (§5.5, §6), `Scenario.op` resolution with the
stop-on-mismatch rule (§5.5, row 7, §5.11), `Scenario.reads` and `sample` (§5.5, §5.5.1,
row 14), the §6 Guards, Sampling and `x-forze-kind` tests, the §7 docs and the changelog. Not
built, as §12 assigns them to later phases: realtime (P3), the soak (P4). Rows 1–4, 9–13 and
15–41 hold as written or do not apply to P2. Row 6 holds: the catalog source is the document
plus the new key. Row 8 holds (D-234). Rows 7 and 14 are refined by D-234 to D-241
and D-245; row 5's timeout is left as P1 built it (D-242); rows 16 and 28 are refined by
D-247 and D-248.

**Drift count: 2.** Sixteen entries, D-233 to D-248: two `drift` (D-240, D-246), fourteen
`spec-gap`. D-240 departs from §5.5's wording, D-246 from §7's; no decision row is departed
from. A fresh-eyes review of the working tree that became `b6375b5bc` raised fifteen findings;
four were refuted. The PR #865 reviews raised eighteen inline findings, three of them raised
by both reviewers, and all fifteen were fixed; of the two checks beside them, coverage was
fixed and docstring coverage refuted; later rounds raised three edge cases on fixed threads,
all fixed, the last by making the body check conservative by construction. The tables at the end record each and where it was fixed. Commit hashes are
those after the branch was rebased for PR #865.

**Where each item lives.** `x-forze-kind` in
[`forze_fastapi/routes/_attach.py`](../src/forze_fastapi/routes/_attach.py)
(`FORZE_KIND_EXTENSION`, `_route_openapi_extra`). `Scenario.op`, `Scenario.reads`, `sample`,
`Sample`, `OpScenario`, `ReadSweep` and `LoadPlan.openapi` in
[`forze_load/plan.py`](../src/forze_load/plan.py); resolution, the read sweep and the sample
pool in [`catalog.py`](../src/forze_load/catalog.py); mix expansion, the sampling phase,
retirement and the early stop in [`engine.py`](../src/forze_load/engine.py); skipped routes
printed by [`forze_cli/load.py`](../src/forze_cli/load.py). P1's API (D-221) is unchanged:
references sit beside `Scenario` in `LoadPlan.scenarios`, as D-221 anticipated.
`forze_load` still imports only `forze` core and `httpx`; nothing under `src/forze_dst`
imports it.

## D-233 — The document is read from `LoadPlan.openapi`, before sign-in, with no credential

- **Touches:** §5.5 ("Resolution"), §5.9 (`openapi_sha256`), row 6 (`LOCKED`), which holds.
- **RFC said:** at start the kit reads the OpenAPI document "from `GET /openapi.json` or from a
  file for deployments that disable docs"; the meta line carries `openapi_sha256`.
- **Found:** the RFC does not say where a plan names the source, whether the fetch carries a
  credential, what a malformed document does, or what the digest is taken over. The kind
  check is validation, and validation runs before any login (§5.11), so the document is read
  before anyone signs in, which means without a credential.
- **Built:** `LoadPlan.openapi: str | Path | Mapping`: a path on the target (default
  `/openapi.json`, refused unless a path, as D-227), a local file, or the parsed document.
  It is read only when the plan names an operation, through the credential client and its
  target guard (D-231). A failed fetch, a non-200 answer, a document with no `paths` object,
  an operation whose `parameters`, `requestBody` or `content` has the wrong shape, or a path
  item, parameter or `requestBody` whose `$ref` cannot be followed (missing, external or
  circular; R-21) stops the run as `load_openapi_unavailable` (exit 2). `openapi_sha256` is the SHA-256 of the
  document as canonical JSON (sorted keys, compact), so a served copy, a file and a mapping
  of one document agree; it is `null` when no document was read.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** `ASSUMED` — the OpenAPI document is read once per run, before
  sign-in and without a credential, from `LoadPlan.openapi`: a path on the target (default
  `/openapi.json`), a local file, or the parsed document; a plan with no operation reference
  reads none, and a document whose docs route is guarded is passed as a file.
  `openapi_sha256` digests the document as canonical JSON.

## D-234 — `Scenario.op` declares `writes=False` by default, checked both ways

- **Touches:** row 7 (`ASSUMED`), row 8 (`LOCKED`), §5.2, §5.5, §5.11.
- **RFC said:** an operation whose `x-forze-kind` "disagrees with the scenario's declared
  `writes`" stops the run; with writes off, validation refuses "any `Scenario.op` whose
  `x-forze-kind` is not `query`"; "`writes` has no default on `Scenario.call`". §5.2's sketch
  gives `Scenario.op` no `writes` at all.
- **Found:** an operation's effect is checked against its route, so a default cannot hide a
  write the way a free callable's could. Row 8's no-default rule is about `Scenario.call`.
- **Built:** `writes=False` by default. The route must confirm the declaration either way: a
  `command` or unmarked route under `writes=False`, and a `query` route under `writes=True`,
  both stop the run before sign-in as `load_op_mismatch`. A `writes=True` reference meets
  P1's guard first (`load_writes_refused`, `load_write_host_refused`), so with writes off
  every operation that is not a `query` is refused, by one code or the other.
- **Class:** `spec-gap`. Row 8 holds: nothing the document does not mark `query` runs while
  writes are off.
- **Proposed row (RFC 0084):** `ASSUMED` — `Scenario.op` defaults to `writes=False`; the
  route's `x-forze-kind` must confirm the declaration either way, and a mismatch stops the
  run before sign-in as `load_op_mismatch`.

## D-235 — A reference must fit its route, and resolve to one route

- **Touches:** row 7, §4 ("operation references fail at start when the operation is gone,
  renamed or changed kind").
- **RFC said:** a missing operation or a kind mismatch stops the run.
- **Found:** a reference can name a real `query` and still fail every call: an unfilled
  `{id}`, a required query parameter or body left out, or a misspelt query name, which
  FastAPI ignores, so the request silently changes. Each is the 422 load §4 wants refused at
  start. An `operationId` can also appear twice; FastAPI only warns.
- **Built:** before sign-in, `load_plan_invalid` when a reference's `path` keys are not
  exactly the path's placeholders, a `params` name is not a query parameter the route
  declares, a required query parameter or body is missing, a body goes to a route that takes
  no JSON (`application/json` or another `application/*+json` type; R-23), or a body lacks a
  field its schema requires at the top level (R-24); `load_op_ambiguous` when the key appears
  more than once. Local `$ref`s are followed, their JSON Pointer escapes decoded (R-22), and
  path items given by `$ref` too. An operation's parameter replaces the path item's of the
  same name and location, as OpenAPI says (R-20). Header and cookie parameters are not
  checked for an explicit reference: the principal's credential may supply them. A body,
  a sample's included, goes out as `application/json` when the route offers it, else with
  the route's first `application/*+json` type as its `Content-Type`, and that type's schema
  is the one read (R-34).
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** `ASSUMED` — an operation reference whose path, query or body
  does not fit the route's OpenAPI declaration, or whose key the document lists more than
  once, stops the run before sign-in.

## D-236 — What a sample sends and what it reads

- **Touches:** row 14 (`ASSUMED`), §5.5.1.
- **RFC said:** `sample("products.list", field="id", size=500)` calls the list operation as
  each principal and keeps the ids that principal can see, bounded by `size`, which the route
  caps at 10,000.
- **Found:** silent on where `size` goes, on the answer's shape, on a sample of an operation
  that writes, and on a sample request that fails.
- **Built:** a sample's operation must be a `query` (`load_op_mismatch` otherwise, whatever
  `allow_writes` says: sampling never writes) that needs no input, a required header or
  cookie included (`load_plan_invalid`; R-16). `size` goes in the JSON body when the body
  schema has a `size` property (`{}` otherwise), and in the query when the route declares
  `size` there and the body has none (R-26). The body the sample sends, `{"size": n}` or
  `{}`, must fit the route's schema by D-240's allowlist rule, the `size` property's own
  `type`, bounds, `enum` and `const` included; otherwise the run is refused before load as
  `load_plan_invalid` (R-35). Values come from the answer's `hits` (forze's
  `Paginated` and `CursorPaginated`) or a bare JSON array; strings and integers only,
  deduplicated, and at most `size` of them, whatever the route answered (R-17). A transport
  error, a non-2xx answer or an answer with no list stops the run as `load_sample_failed`;
  no value at all is `load_sample_empty`. Both name the principal and the operation, never a
  value. A `size` outside 1–10,000 is refused when the `Sample` is built. Samples run one
  after another, after sign-in, on the request client, outside every measurement, each with
  the principal's credential read again, so a long sampling phase refreshes it (R-27).
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** `ASSUMED` — a sample reads a `query` operation that needs no
  input, sending `size` as the body's or the query's `size`, and keeps the field's string and
  integer values from `hits` or a bare array; a failed or unreadable answer stops the run
  before load as an empty one does.

## D-237 — Equal samples share one list per principal

- **Touches:** row 14 ("retires the scenario for that principal").
- **Found:** two scenarios can draw from one list (`products.get` and a write on
  `sample("products.list")`). An id that answers 404 to one is gone for the other.
- **Built:** a `Sample` is a value (operation, field, size). Scenarios with equal samples
  share one list per principal, read once; a 404 drops the id for all of them, and an
  emptied list retires every scenario of that principal that uses it.
- **Class:** `spec-gap`. Its row is proposed with D-238.

## D-238 — `sample_exhausted`, `cut_short`, and a principal with nothing left

- **Touches:** row 14, §5.5.1, §5.6 (the knee), row 36 (exit codes).
- **RFC said:** a sample emptied during the run "retires that scenario for that principal,
  and the step row records `sample_exhausted` for it", and "with nothing left, the run stops
  and the summary says why".
- **Found:** silent on the field's shape, on when the run stops, on a call already under way
  when its sample empties, and on the knee. One call is a discovery: a call picks its
  scenario, then waits on its credential (D-228), and the sample can empty in between.
- **Built:**
  - `sample_exhausted` is a list of `{"principal", "scenario"}` in the row of the step during
    which it happened, its drain included; absent otherwise;
  - a principal left with nothing ends the current step at once and stops the run: `stopped`
    is the step's key plus `"reason": "sample_exhausted"` and `"principal"`; the run
    finishes, exit 0 (row 36);
  - a step whose window a stop ended early says `"cut_short": true` and is left out of the
    knee search: it measured a shorter window and a smaller mix. A stop that lands while a
    whole step drains leaves that step whole (R-8);
  - a call that finds its sample empty when it sends sends nothing and is not counted;
  - a 404 drops a sampled value only from a request that carried exactly one: with two, the
    answer does not say which is gone, and dropping both could retire scenarios whose ids
    still exist (R-19). Such a scenario then keeps answering `not_found`, counted in the row,
    and is never retired;
  - once the run halts, the open model's arrivals stop, so the halted step's drain sends
    nothing no row would count (R-29).
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** `ASSUMED` — scenarios with an equal sample share it per
  principal; `sample_exhausted` lists `{principal, scenario}` in the row of the step it
  happened in; a principal left with nothing ends that step and stops the run with
  `stopped.reason: "sample_exhausted"`, a finished run; a step a stop cut short says
  `cut_short` and is never a knee; a 404 drops a sampled value only when the request carried
  one.

## D-239 — A generated id route samples the `list` of its namespace

- **Touches:** §5.5 ("Ids come from §5.5.1"), rows 7 and 14.
- **RFC said:** generated reads take their ids from sampling.
- **Found:** not from which list operation. The document does not link `products.get` to
  `products.list`; forze's keys do, by namespace (`ns.key(DocumentKernelOp.GET)`).
- **Built:** an id route `<ns>.<op>` samples `<ns>.list` with `field="id"` and `size=500`. It
  must be one `query` route that needs no input; otherwise the id route is skipped as
  `no '<ns>.list' query to sample ids from`. The empty-sample rule holds for generated
  routes too: a sweep over a namespace with no rows a principal can see stops the run before
  load, as an explicit reference does.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** `ASSUMED` — a generated id route samples the `list` operation
  of its key's namespace (`orders.list` for `orders.get`), and is skipped without one; an
  empty sample stops the run for a generated route as for an explicit one.

## D-240 — The sweep's input rule: at most an id, and a body that requires nothing

- **Touches:** row 7, §5.5 ("empty, paginated, or an id with optional `rev`").
- **RFC said:** generated for routes whose input is empty, paginated, or an id with an
  optional `rev`.
- **Found:** "paginated" has no marker in the document. forze's list bodies (`page` and
  `size`, or `size`, `after` and `before`, with `filters` and `sorts`) require no field, and
  `{}` is valid for each; `agg_list` requires `aggregates`.
- **Built:** a `query` route is generated when its required parameters are at most `id`
  (path, REST style; or query, RPC style), with no required header or cookie (R-16), and a
  required JSON body, if any, resolves (R-21) and accepts `{}`, the exact body sent. An
  optional body is left out. The body check is conservative by construction (R-35): it
  reads only `type`, `properties`, `required`, `minProperties`, `maxProperties`, `enum`,
  `const`, `additionalProperties` and `nullable`, plus annotations (`title`, `description`,
  `default`, `example`, `examples`, `deprecated`, `readOnly`, `writeOnly`, `format`,
  `$comment`). A schema with any other keyword at its top level (`allOf`, `anyOf`, `oneOf`,
  `not`, `if`, `patternProperties` and the rest) is skipped rather than half read, which
  replaces the keyword-by-keyword checks of R-3, R-18 and R-33. The body is sent as `{}`, so
  the route's default page size applies; `rev` is never sent. Every other `query` route the
  prefix matches is skipped with its reason: `needs ['q']`, `needs ['header X-Region']`,
  `its body requires ['aggregates']`, `takes a body that is not JSON`, `its body schema
  cannot be resolved`, `its body schema uses keywords the kit does not evaluate: not`,
  `its body cannot be an empty object`, `appears 2 times in the document`. This is wider
  than "paginated": a body whose fields are all optional is generated even when it does
  not paginate. The request is one the schema accepts, not a guess.
- **Class:** `drift`. §5.5 names an input class; the build tests a wider one, because the
  named class cannot be read off the document.
- **Proposed row (RFC 0084):** `ASSUMED` — the read sweep generates a `query` route whose
  required parameters are at most `id` (path or query) and whose required JSON body schema,
  read only through an allowlist of keywords, accepts `{}`; every other `query` route the
  prefix matches is recorded as skipped with its reason.

## D-241 — A sweep is one mix entry, and skipped routes go in the meta line

- **Touches:** §5.5 ("listed as skipped"), §5.9 (meta), §5.4 (mixes).
- **Found:** a mix names scenarios before the document is read, so it cannot name generated
  ones, and "listed" has no place in the RFC's output.
- **Built:** `Scenario.reads(prefix, name="reads")` is one name in mixes; its weight is split
  evenly between its generated scenarios, which rows and meta name by operation key. A mix
  of plain scenarios keeps its integer weights, so P1's picks are unchanged. `plan.scenarios`
  in the meta line gives each scenario `writes`, a reference its `operation`, and a
  generated one its `group`; `plan.skipped` maps each skipped key to its reason, and
  `forze load run` prints them. An operation another scenario of the plan names, by its
  scenario name, as the operation of a `Scenario.op` under another name (R-25), or through
  an earlier sweep, is skipped as `named by another scenario`, so a mix never calls it twice
  over. A sweep that generates nothing stops the run as `load_op_missing`.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** `ASSUMED` — a read sweep is one mix entry whose weight is split
  evenly between its generated scenarios, named by operation key; skipped routes are recorded
  in the meta line's `plan.skipped` and printed by the CLI; a sweep that generates nothing
  stops the run.

## D-242 — `x-deadline-seconds` is not read; every request keeps `timeout_s`

- **Touches:** §5.3 ("a per-request timeout from the plan, or from `x-deadline-seconds` plus a
  margin when the operation declares one"), row 5, §12.
- **RFC said:** as quoted; row 5 sizes the in-flight cap from "the longest timeout any
  scenario can have".
- **Found:** §12 places this in no phase. P1 had no operations, so it built one plan-wide
  timeout; P2 is the first phase with a route to read the key from. Per-scenario timeouts
  would change the request timeout per call, the in-flight cap (row 5) and the drain wait
  (D-229), all sized from one value today.
- **Built:** nothing. Operation references use `LoadPlan.timeout_s`; the docs page says so.
- **Class:** `spec-gap` (phasing).
- **Proposed row (RFC 0084):** `ASSUMED` — every request uses the plan's `timeout_s`; a
  per-operation timeout from `x-deadline-seconds` is demand-gated, since the in-flight cap and
  the drain wait would then be sized per scenario.

## D-243 — The wire names are pinned, the tenant header to core's constant

- **Touches:** §5.2, §6 ("wire-name constants pinned to `forze_fastapi`'s"), row 31, §9.
- **Found:** P1 restated `X-Tenant-Id` with no pin test. Its server constant is core's
  `TENANT_ID_HEADER`, not `forze_fastapi`'s, and `x-forze-kind` had no constant before P2.
- **Built:** `FORZE_KIND_EXTENSION` in `forze_fastapi.routes._attach`, which
  `_route_openapi_extra` uses. `tests/unit/test_forze_load/test_load_wire_names.py` pins
  `forze_load`'s `x-forze-kind` to it, `query` and `command` to `OperationKind`, and
  `X-Tenant-Id` to core's constant. The test imports both packages directly; `forze_load`
  imports neither.
- **Class:** `spec-gap`.

## D-244 — `forze_load` stays D4 in the skills census though its trigger fired

- **Touches:** nothing in the RFC; D-224's trigger, "RFC 0084 P2 (operation references from
  OpenAPI) lands".
- **Found:** P2 gives a worked example something forze-specific to show (`Scenario.op` against
  a generated route). Moving the unit to D1 needs a reference in the published `skills/`
  corpus, which is written for app authors and is outside §12's P2.
- **Built:** nothing. `tools/skills_check/coverage.toml` is unchanged, rationale and trigger
  included, so once this lands its rationale describes the past. A follow-up moves
  `forze_load` to D1 with a worked example.
- **Class:** `spec-gap`.

## D-245 — A server path in the document must be in the base URL

- **Touches:** §5.5 ("takes its method, path and parameters"), §4.
- **Found (review R-4):** FastAPI behind a `root_path` lists it as the first server
  (`/api/v1`) and keeps its paths without it. A base URL without the prefix sends every
  request to a path that 404s, and each 404 drains a sample, so the run reads as deleted data
  and ends in `sample_exhausted` instead of a configuration error.
- **Built:** when the document's first server is a relative path, the base URL's path must end
  with it, or the run stops before sign-in as `load_plan_invalid`. An absolute server, or
  none, leaves the base URL to decide. Requests stay relative to the base URL, so a prefix in
  it reaches every route.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** `ASSUMED` — a document whose first server is a path is
  refused unless the base URL ends with that path.

## D-246 — P2's `forze_load` changes amend P1's unreleased changelog entry

- **Touches:** §7 ("A `CHANGELOG.md` `Added` entry per phase. P2's `x-forze-kind` gets its own
  line").
- **Built:** `x-forze-kind` has its own `Added` line, as §7 asks. `Scenario.op`,
  `Scenario.reads` and `sample()` are folded into the `forze_load` entry P1 added, which has
  not been released: the changelog records net change per release (`keep-a-changelog`), and
  AGENTS.md gives the changelog's format to that skill.
- **Class:** `drift`.

## D-247 — A step that retired scenarios stops the knee search

- **Touches:** row 16 (`ASSUMED`), as amended by rows 34, 35 and 41; §5.6; D-238.
- **RFC said:** a `client_saturated` or `misconfigured` step is never the knee and never
  confirms one. Nothing is said of a step whose mix changed.
- **Found (PR #865 review, R-28):** when a sample empties and the principal keeps other
  scenarios, the ramp carries on with another mix. Goodput across that step compares two
  mixes, so a knee named or confirmed there may be the mix's, not the server's.
- **Built:** a row with `sample_exhausted` blocks the search as a saturated or misconfigured
  row does: never named, never a confirmation, and the summary's note reads
  `mix changed at {…}` (or `unconfirmed: the next step was mix changed at {…}`). A
  retirement in a step's drain counts too, since the steps after it run the new mix.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** `ASSUMED` — a step that retired scenarios (`sample_exhausted`)
  is never the knee and never confirms one, and the search stops there; it amends row 16.

## D-248 — `compare` never gates on a step a stop cut short

- **Touches:** §5.9 (`compare`), row 28 (`ASSUMED`), row 36, D-238.
- **RFC said:** `compare` matches rows by kind and workers or rate, and `--fail-on` exits 1
  past a threshold.
- **Found (PR #865 review, R-30):** a `cut_short` row measured a shorter window and a smaller
  mix. Matched against a whole step it gives deltas that can fail a gate on their own.
- **Built:** a matched step either run cut short is printed, with a warning
  `workers=…: cut short in head, not gated`, and no threshold is applied to it. A gate left
  with only such steps compared nothing and is refused as `load_compare_empty`, exit 2, as a
  gate with no matched step already was (Unit 20, R-36).
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** `ASSUMED` — `compare` reports a step either run cut short and
  never gates on it; a `--fail-on` with no whole step in both runs is refused.

## Review findings — 2026-11-05

Fresh-eyes review of the working tree that became `b6375b5bc`. Every fix has a test that
fails without it; R-12's was checked by removing the branch it covers.

| # | Severity | Finding | Status |
|---|---|---|---|
| R-1 | Risk | A key the document lists twice under two kinds vanished from the sweep | Fixed in `c4523113c`: skipped as `appears 2 times in the document` |
| R-2 | Bug | `"parameters": null`, a parameter without a name, or a `requestBody` or `content` that is not an object raised `TypeError`: exit 1 with a traceback | Fixed in `c4523113c`: `load_openapi_unavailable`, exit 2 (D-233) |
| R-3 | Risk | A body schema built from `allOf`, `anyOf` or `oneOf` looked as if it required nothing, so the sweep would send `{}` into 422s | Fixed in `c4523113c`: skipped with its reason (D-240) |
| R-4 | Risk | A path item given by `$ref` was ignored, and a server path missing from the base URL turned every request into a 404 that drained the samples | Fixed in `c4523113c`: the `$ref` is followed (D-235); the server path is checked (D-245) |
| R-5 | Design | A `query` route on `PUT`, `PATCH` or `DELETE` would run while writes are off | Refuted: rows 6 and 8 make the catalog's kind, as `x-forze-kind`, the test; forze binds no `query` to those verbs, and a verb rule would second-guess the key the RFC chose because the verb cannot tell (§3.1) |
| R-6 | Risk | An undotted key `get` samples `list` | Refuted: the namespace rule (D-239) at the root namespace, applied as it is to `orders.get` |
| R-7 | Question | Does a sample request go through the guarded client | Confirmed: both clients carry the target guard (D-231), so a document path naming a host is refused before sending |
| R-8 | Bug | The knee left out the last row on any stop, a whole step when the stop landed in its drain | Fixed in `ef1ceb8aa`: only a row whose window a stop ended early says `cut_short` and is left out (D-238) |
| R-9 | Question | A stop during warm-up wrote a zero-length row as an ordinary step | Fixed in `ef1ceb8aa`: the row says `cut_short` |
| R-10 | Risk | A retirement after the last row is written never reaches a row | Refuted: calls answering after the last row were sent outside every step's window (D-229), and the run is over |
| R-11 | Risk | A failed sample leaves a file with only its meta line | Refuted: a failed sign-in has done so since P1; `read_run` reads a file with no summary, and `compare` refuses a gate that matched no step (Unit 20, R-36) |
| R-12 | Test | No test reached the branch where a call's sample empties while it waits on its credential | Fixed in `ef1ceb8aa`: two workers and a credential that waits; the test fails with the branch removed |
| R-13 | Test | No cases for path-level parameters, a path item `$ref`, servers, mixed kinds or malformed shapes | Fixed in `c4523113c`; undotted keys stay as R-6 says |
| R-14 | Test | The ids test passed even if the run never reached load | Fixed in `ef1ceb8aa`: it asserts the sampled ids were called |
| R-15 | Test | `importorskip("fastapi")` skipped the wire-name pins where fastapi is absent | Fixed in `ef1ceb8aa`: imported directly, as Unit 20's R-11 did for uvicorn |

## Review findings — 2026-11-06 (PR #865)

CodeRabbit's and CodeAnt's reviews of `ffd097bd7`. Findings raised by both are one row. Every
fix has a test that fails without it.

| # | Severity | Finding | Status |
|---|---|---|---|
| R-16 | Bug | A sweep or a sample sent no required header or cookie, so the route refused every call | Fixed in `6eea27d8c`: skipped as `needs ['header X-Region']`, or refused for a sample (D-236, D-240) |
| R-17 | Bug | A sample kept every id a route answered, past `size`, when the route ignored `size` | Fixed in `1706a93a4`: at most `size` values (D-236) |
| R-18 | Bug | A required body whose schema is an array, a scalar or has `minProperties` got `{}` from the sweep | Fixed in `6eea27d8c`: skipped as `its body cannot be an empty object` (D-240) |
| R-19 | Bug | A 404 on a request with two sampled values dropped both, which could retire scenarios whose ids still exist | Fixed in `1706a93a4`: a 404 drops a value only from a request that carried one (D-238) |
| R-20 | Bug | An operation's parameter did not replace the path item's of the same name and location, so a required flag the operation relaxed still held | Fixed in `6eea27d8c`; raised by both reviewers (D-235) |
| R-21 | Bug | A `$ref` that is missing, external or circular read as a schema that requires nothing | Fixed in `6eea27d8c`: a body schema like that is skipped; a parameter, `requestBody` or path item like that refuses the document (D-233, D-240) |
| R-22 | Bug | A `$ref` with `~1`, `~0` or percent escapes did not resolve | Fixed in `6eea27d8c`: JSON Pointer tokens are decoded (D-235) |
| R-23 | Bug | `Scenario.op` sent a JSON body to a route that takes only a form or multipart | Fixed in `6eea27d8c`: refused; `application/*+json` counts as JSON. Raised by both reviewers (D-235) |
| R-24 | Bug | An explicit body was checked for presence only, not for the fields its schema requires | Fixed in `6eea27d8c`: the top-level required fields are checked when the schema states them plainly (D-235) |
| R-25 | Bug | A sweep generated an operation a `Scenario.op` already called under another name, so a mix sent it twice the traffic | Fixed in `6eea27d8c`; raised by both reviewers (D-241) |
| R-26 | Bug | A sample sent no `size` query when the route had a body without a `size` field | Fixed in `1706a93a4` (D-236) |
| R-27 | Risk | Sampling read the credential once per principal, so a long sampling phase could outlive the token | Fixed in `1706a93a4`: read again for each sample (D-236) |
| R-28 | Bug | A knee could be named or confirmed across a step that retired scenarios, comparing two mixes | Fixed in `a92b81490` (D-247) |
| R-29 | Risk | The open model's arrivals kept sending while a halted step drained | Fixed in `a92b81490`: they stop at the halt (D-238) |
| R-30 | Bug | `compare --fail-on` gated a step one run had cut short against a whole one | Fixed in `a92b81490` (D-248) |
| R-31 | Docs | The review body's docstring-coverage pre-merge check | Refuted, as Unit 20's R-34: no repository gate sets a threshold. The public methods of `SamplePool` gained docstrings in `6eea27d8c` |
| R-32 | Test | Codecov's patch check: refusal paths in `catalog.py` and three guards in `engine.py` untested | Fixed in `36bfab79f`. Three `engine.py` lines stay uncovered, all from P1 and outside this patch: `inflight_cap`'s guard for a rate or timeout at or below zero, which validated profiles never reach; a scenario error raised during a step's drain; and a ramp whose worker count falls |

## Review findings — 2026-11-06 (PR #865, second round)

CodeRabbit's re-reviews of `73c2d1742` and `c8544032e`, on two threads the first round fixed.

| # | Severity | Finding | Status |
|---|---|---|---|
| R-33 | Bug | A body schema with an `enum` that leaves `{}` out, or a `const` other than `{}`, still passed as taking an empty object, so a sweep or sample could send `{}` | Fixed in `7d1f30b09`: skipped as `its body cannot be an empty object`; an `enum` listing `{}` or a `const` of `{}` is generated (D-240) |
| R-34 | Bug | A route that declares only `application/merge-patch+json` or another `application/*+json` passed resolution, but its body went out as `application/json`, which such a server may refuse with 415 | Fixed in `3a2dc88eb`: the body carries the route's own JSON type as its `Content-Type`; a route that also offers `application/json` gets that (D-235) |
| R-35 | Bug | Two more bodies passed the empty-object check: a schema with `not` that refuses `{}`, and a sample's `{"size": 500}` against a `const` of `{}` or an `enum` that lacks it. Patching keyword by keyword would not converge | Fixed in `6217bff32`, by construction: only an allowlist of keywords is evaluated, a schema with any other top-level keyword is skipped as `its body schema uses keywords the kit does not evaluate: …`, and the exact body sent is judged, a sample's `size` included (D-236, D-240) |

## Decision-row outcomes — 2026-11-06 (RFC 0084)

The maintainer accepted D-233, D-234, D-235, D-236, D-237 with D-238, D-239, D-240, D-241,
D-242, D-245, D-247 and D-248 as proposed, now RFC 0084 §11 rows 42 to 53. Row 48, from the
drift D-240, amends row 7 and widens §5.5's input class; row 52, from D-247, amends row 16.
The drift D-246 is accepted as a departure from §7, without a row. D-244 is accepted:
`forze_load` stays D4 in the skills census, and #868 moves it to D1 with a worked example.
D-243 proposed no row.

| RFC | Row | Outcome | Grade | Decision | From |
|---|---|---|---|---|---|
| 0084 | 42 | Accepted | `ASSUMED` | A plan with an operation reference reads the OpenAPI document once, before sign-in and without a credential, from `LoadPlan.openapi`; one without reads none | D-233 |
| 0084 | 43 | Accepted | `ASSUMED` | `Scenario.op` defaults to `writes=False`, and the route's kind, absent or unknown counting as `command`, must confirm it either way | D-234 |
| 0084 | 44 | Accepted | `ASSUMED` | A reference with misfit path keys or query names, a missing required input, or a body lacking a top-level required field, or whose key is listed twice, stops the run before sign-in | D-235 |
| 0084 | 45 | Accepted | `ASSUMED` | A sample reads a `query` operation that needs no input; a failed or unreadable answer stops the run before load | D-236 |
| 0084 | 46 | Accepted | `ASSUMED` | Equal samples are shared per principal; `sample_exhausted` stops the run as finished, and a `cut_short` step is never a knee | D-237, D-238 |
| 0084 | 47 | Accepted | `ASSUMED` | A generated id route samples its namespace's `list`, and is skipped without one | D-239 |
| 0084 | 48 | Accepted, **amends row 7** | `ASSUMED` | The sweep generates a `query` route needing at most an id, whose required body, if it has one, accepts `{}` | D-240 |
| 0084 | 49 | Accepted | `ASSUMED` | A sweep is one mix entry split evenly; skipped routes go in `plan.skipped` | D-241 |
| 0084 | 50 | Accepted | `ASSUMED` | Every request uses the plan's `timeout_s`; `x-deadline-seconds` is demand-gated | D-242 |
| 0084 | 51 | Accepted | `ASSUMED` | A document whose first server is a path is refused unless the base URL ends with it | D-245 |
| 0084 | 52 | Accepted, **amends row 16** | `ASSUMED` | A step that retired scenarios is never the knee, never confirms one, and stops the search | D-247 |
| 0084 | 53 | Accepted | `ASSUMED` | `compare` never gates on a cut-short step; a `--fail-on` with no whole step in both runs is refused | D-248 |

---

# Unit 22 · RFC 0083 P2 — the minimal collector recipe

Branch `docs/otlp-collector-recipe`, cut from `main` at `6409668d2`. RFC 0083 P2 per §12 and
§7: the minimal collector recipe, `otelcol-contrib` with an `otlp` receiver and a `prometheus`
exporter, as a config asset and a compose service, covered by the observability-assets
integration test. No P3: the Redis/Valkey store stays demand-gated (row 4). Rows 1 to 22 hold
as written. Row 4 assigns the recipe to P2, row 1 holds inside it (each process stays its own
series, labelled `instance`), and row 3 holds (no change under `src/`, no dependency, no
extra). The other rows govern the snapshot mode and do not apply.

**Drift count: 0.** Three entries, D-250 to D-252: two `spec-gap`, one `discovery`.

**Where each item lives.** The config is
[`pages/docs/running-in-prod/assets/otel-collector/config.yaml`](../pages/docs/running-in-prod/assets/otel-collector/config.yaml),
pinned in the docs to `otel/opentelemetry-collector-contrib:0.130.0`, the image
`tests/integration/test_forze/test_telemetry_otlp.py` already pins. The compose service and
the Prometheus scrape job are snippets in
[`grafana-stack.md`](../pages/docs/running-in-prod/grafana-stack.md), section "One collector,
one scrape", which a table in "Pull metrics, and why not" sets beside the snapshot mode, with
when to pick which. The snapshot section's "One host" note and `observability.md` link to it.
[`test_observability_assets.py`](../tests/integration/test_forze/test_observability_assets.py)
covers the config in both tiers, as it covers `config.alloy`: Tier 1 runs the collector's
`validate`, which rejects an unknown key, and Tier 2 runs the shipped file itself, not a copy,
between two `bootstrap_telemetry` workers and a real Prometheus that scrapes it with the
documented job. Three sabotages each failed it: an unknown exporter key (Tier 1),
`add_metric_suffixes: true` (Tier 2), and `honor_labels: false` in the scrape job (Tier 2).
`CHANGELOG.md` gets one `Added` entry, per §7.

## D-250 — Freshness is the app's export interval, and a silent process lingers until `metric_expiration`

- **Touches:** §5.1's table ("Freshness: Collector's export interval"; "Clock: Collector's").
  No row.
- **RFC said:** the recipe's freshness is the collector's export interval.
- **Found:** the `prometheus` exporter is a pull endpoint. The collector exports nothing on an
  interval; it serves the latest data point it holds when Prometheus scrapes. Freshness is each
  process's push interval, `bootstrap_telemetry(metric_export_interval=...)` (15 s by
  default), plus the scrape interval. A process that stops pushing keeps its last values
  until the exporter's `metric_expiration` passes (5 minutes by default), and `up` describes
  the collector, so no scrape status shows the gap.
- **Class:** `spec-gap`. The exporter's documentation says so; the table did not look.
- **Consequence:** the config sets `metric_expiration: 5m` explicitly, so the reader sees the
  knob. The docs state freshness as the export interval plus the scrape interval, say to keep
  `metric_export_interval` well under `metric_expiration`, and give
  `count by (job) (target_info)` below the count you run, or absent, as the alert for a
  missing process: the recipe's counterpart of `count(forze_metrics_snapshot_age_seconds)`.
  Tier 2 asserts one `target_info` series per worker.
- **Proposed row (RFC 0083):** none.

## D-251 — The recipe gives the push path's names and labels, with `honor_labels: true`

- **Touches:** §7's P2 bullet and §3 ("the pull path's names differ from the Alloy path's").
  No row covers which names the recipe gives.
- **RFC said:** a minimal collector, OTLP in, Prometheus out. Nothing on names or labels.
- **Found:** the exporter's default adds suffixes (`forze_operations_total`,
  `forze_operation_duration_milliseconds_bucket`) and puts `job` and `instance` on every series,
  from `service.name` and `service.instance.id`. A Prometheus scrape job without
  `honor_labels: true` renames those two to `exported_job` and `exported_instance`. Every
  `by (job)` in the shipped dashboards and alert rules then groups all services under the
  collector's job. With suffixes off and `honor_labels: true`, the names and labels are
  exactly the Alloy path's, so those assets apply as they stand.
- **Class:** `spec-gap`.
- **Consequence:** the config sets `add_metric_suffixes: false`, and the documented scrape job
  sets `honor_labels: true`, each with its reason in a comment. The pinned 0.130.0 knows only
  `add_metric_suffixes`, and rejects `translation_strategy` as an unknown key; 0.164.0 accepts
  both. A later pin must keep the same output, which Tier 2 checks.
- **Proposed row (RFC 0083):** `ASSUMED`. The collector recipe turns metric name suffixes off,
  and its documented scrape job sets `honor_labels: true`, so its names and `job`/`instance`
  labels are the Alloy path's, and the shipped dashboards and alert rules apply to it.

## D-252 — The recipe carries metrics only, so the app turns traces off

- **Touches:** §7's P2 bullet ("an `otlp` receiver and a `prometheus` exporter"). No row.
- **RFC said:** OTLP in, Prometheus out.
- **Found:** the OTLP receiver serves only the signals that have a pipeline. Measured on
  0.130.0, `POST /v1/traces` answers `404` when the config has no traces pipeline, and
  `bootstrap_telemetry` installs a tracer provider by default, so every trace export fails.
- **Class:** `discovery`. It shows only once a real collector answers.
- **Consequence:** the docs call `bootstrap_telemetry(..., traces=False)` and say to add a
  traces pipeline, or use the full stack, to keep traces. The config's comment says the same.
  No traces pipeline to a `nop` exporter: that would swallow spans the reader may think are
  kept.
- **Proposed row (RFC 0083):** none.

## Decision-row outcomes — 2026-11-06 (RFC 0083)

The maintainer accepted D-251 as proposed, now RFC 0083 §11 row 23. D-250 and D-252 proposed
no row.

| RFC | Row | Outcome | Grade | Decision | From |
|---|---|---|---|---|---|
| 0083 | 23 | Accepted | `ASSUMED` | The collector recipe turns name suffixes off and its scrape job sets `honor_labels: true`, so the shipped dashboards and alerts apply | D-251 |

---

# Unit 23 · RFC 0084 P3 — realtime subscribers, delivery latency and the storm

Branch `feat/load-realtime`, cut from `main` at `bad754b62`, fast-forwarded to `6706f8444`
(the maintainer's answers to Unit 21) and rebased onto `888489579` once P4 landed (Unit 24,
#872). Commit hashes below are those after the rebase. RFC 0084 P3 per §12: SSE and WebSocket
subscribers, send → delivery and answer → delivery, the storm with resume (§5.7, rows 19 to
21), the §6 Realtime and parser tests, the §7 docs and the changelog. Not built here, as §12
assigns it to P4: the soak, the `/metrics` parser and drift, which Unit 24 records; a soak
still opens no subscribers (its D-280). Socket.IO stays out (§8). Rows 1–18, 22–53 hold as
written or do not apply to P3. Row 19 holds: both latencies run on the one process's
monotonic clock. Rows 20 and 21 are refined by D-254 to D-263; row 2 holds
(D-255).

Every file:line §3.4 and §5.7 cite was checked against `6706f8444`, and holds at `888489579`,
which changed nothing under the realtime routes, the hub or the mailbox. Only line numbers moved:
the SSE route is `sse.py:539` (cited `:537`), the resume `:408-439` (`:406-437`), the draining
answer `:272-288` (`:270-286`), the frame `:242-256` (`:240-254`), the end of an unconfirmed
replay `:744-751` (`:748-749`); the mailbox's 1000 is `forze_kits/integrations/realtime/mailbox.py:55`
(`:48`), the replay's 8 rounds `forze/application/integrations/realtime/replay.py:88` (`:82`),
and the hub's 256-slot queue `hub.py:123-128` (`:120-126`). `ws.py:383`, `:637`, `:118`,
`hub.py:157-160`, `:174`, `:274`, `sketch.py:99-100`, `:167-174`, `lifecycle.py:164-170` and
`enrichment.py:42` are where the RFC says. What each says holds.

**Drift count: 1.** Eighteen entries, D-253 to D-269a: one `drift` (D-267), fifteen
`spec-gap`, two `discovery`. D-267 departs from §7's wording as D-246 did; no decision row is
departed from. A fresh-eyes review of `6b5f23939` raised ten findings, one of them already
found and under way; all ten were fixed in `25b30b058`. An independent review of `6eee4046d`
raised fourteen more, one of them the maintainer's decision that a 5xx is retried (R-11); all
were fixed in `0d4f4a604`. On PR #873, CodeRabbit raised thirteen threads and CodeQL one
alert: the maintainer's `7a24a2618`, `9b55f54a6` and `7b726164f` answer the alert, five threads
and one more finding, and `91ae47db9` the other eight (R-25 to R-37). The tables at the end record
each.

**Where each item lives.** `Realtime`, the phases, matching, the storm and the reconnect rules
in [`forze_load/realtime.py`](../src/forze_load/realtime.py); `Frame`, the event-stream parser
and the WebSocket client in [`_wire.py`](../src/forze_load/_wire.py). The engine gains three
things in [`engine.py`](../src/forze_load/engine.py): `run()` takes `Realtime` as a profile
beside the ramps and P4's `Soak`, and calls its `drive`; `_Run.on_response` hands each answer
to the realtime run; and the meta line's profile filter leaves out callables and fields marked
unrecorded. A password session's refresh in [`auth.py`](../src/forze_load/auth.py) is shielded
from its caller's cancellation (D-269a). `forze_load` still imports only `forze` core and
`httpx`; `uv.lock` and the `load` extra are unchanged.

## D-253 — A realtime run is a profile for `run()`, from Python only

- **Touches:** §5.7 ("`Realtime(transport=..., path=..., subscribers=N, principals=...,
  topics=...)`"), §5.2 (`--profile ramp|open|soak`). No row says where realtime plugs in.
- **RFC said:** the subscriber spec, writes "at a set rate", and a storm, with no entry point.
- **Built:** `run(plan, Realtime(...))`, a profile beside `ClosedRamp`, `OpenRamp` and, since
  the rebase, P4's `Soak`.
  It carries the streams (`transport`, `path`, `subscribers`, `principals`, `topics`,
  `batch`), the writes (`rate`, `writers`, `duration_s`), the matching (`match`, `key_of`,
  `audience`, `timeout_s`) and the storm (`storm`, `resume`). A number refuses a bool, which
  Python would read as 1 (R-26). Its principals and writers are checked against the plan with
  the plan's validation, before the document is read or anyone signs in. `forze load run`
  gains no realtime model: `match` and `key_of` are code, which a command line cannot carry.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** `ASSUMED` — a realtime run is `run(plan, Realtime(...))`, a
  profile beside the ramps, checked against the plan before sign-in; it runs from Python only,
  and `forze load run` has no realtime model.

## D-254 — The writes are the writers' mixes, as open-model arrivals at `rate`

- **Touches:** §5.7 ("A write scenario runs at a set rate"), row 5.
- **RFC said:** one write scenario at a rate; silent on who sends it and how it is scheduled.
- **Found:** a write runs as a principal, a principal-addressed event depends on who writes,
  and a write that is an operation reference may need a sample. The open model already
  schedules arrivals at a rate, caps what is in flight and counts late sends.
- **Built:** the writes are the open model's arrivals at `rate`, constant spacing, over
  `writers` (every principal by default) by weight, each picking a scenario from its mix.
  `key_of` returns `None` for an answer that emits nothing, so a mix may hold reads. The
  writes' own row fields are the open model's (`"latency": "open"`, from the intended send);
  send → delivery runs from the instant the scenario starts sending, credential time left out
  as in P1. The write guard applies unchanged.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** `ASSUMED` — a realtime run's writes are open-model arrivals at
  `rate` over its `writers`' mixes, by weight; send → delivery runs from the scenario's send.

## D-255 — The WebSocket client is read-only RFC 6455 over httpx's upgrade

- **Touches:** §5.7 (`transport="ws"`), row 2 (`LOCKED`, the `load` extra is httpx only),
  row 31.
- **RFC said:** WebSocket subscribers; names no client.
- **Found:** httpx has no WebSocket client. `websockets` is installed only through
  `uvicorn[standard]`, the `fastapi` extra; adding it to `load` would break row 2.
- **Built:** `_wire.ws_connect` sends the upgrade through `httpx.AsyncClient.stream`, so the
  run's target guard, cookie policy and credential headers apply, and reads frames off the
  upgraded connection httpx hands back (`network_stream`). It reads text messages, fragments
  included and kept across a pong between them (R-7), skips binary ones, answers pings, sends
  one ping of its own (D-256), masks with `secure_random_bytes`, and sends no message. It
  checks the 101's `Upgrade`, `Connection` and `Sec-WebSocket-Accept`; a 101 without them is an
  error (R-17). It echoes the server's close, and closes with the code sent on a protocol
  violation: 1002 for a masked frame, a reserved bit, a reserved opcode, or a control frame
  that is fragmented or over 125 bytes, a continuation with no message open, a new data frame
  inside a fragmented one, or a close with a one-byte status (R-14, R-17, R-29); 1007 for text
  that is not UTF-8 (R-17); 1009 for a frame or a message over 16 MiB (R-16). A broken
  connection reads as 1006. The event-stream reader splits lines itself, on CR, LF and CRLF
  only, drops one leading byte-order mark (R-21), and breaks the stream on a line or an event
  over 16 MiB, every completed line checked and data counted in UTF-8 bytes (R-8, R-16, R-28).
  A `retry:` too large to convert is ignored, the last one standing (R-31). Each dispatch sets
  the resume id from the last `id:`, whether the block carried data or not, an empty `id:`
  clears it, and the id outlives a connection, as the event-stream format says (R-37). Row 2
  holds.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** `ASSUMED` — the WebSocket transport is a minimal read-only
  RFC 6455 client over httpx's HTTP/1.1 upgrade; it checks the handshake, answers pings,
  echoes the close, sends no message and closes on a protocol violation, so the `load` extra
  stays httpx only.

## D-256 — A WebSocket counts as open when its first ping is answered

- **Touches:** §5.7 ("open time", "failed opens"; "WS: close 1012").
- **Found:** forze accepts a refused WebSocket before closing it with 1008, so the close
  reason reaches the client (`ws.py:512-513`), and a draining one before closing it with 1012
  (`:476-477`). A 101 is therefore not an open stream. A healthy socket sends nothing until it
  has a frame to send, so waiting for a frame would stall an idle stream's open.
- **Built:** after the 101 the client pings. The open counts when a pong or a message comes
  back first, timed at the 101. A close before either is a draining answer (1012), a refusal
  (1008) or an error (any other code), as D-257 counts them.
- **Class:** `discovery`. Its row is proposed with D-257.

## D-257 — What each end of a stream counts as, and a run where none opens

- **Touches:** §5.7 ("failed opens and open streams"; "Draining answers are reconnects …
  never errors"), row 21.
- **RFC said:** draining answers are reconnects with the server's `retry:`. Silent on any
  other status, on transport errors, on a stream the server ends, on a WebSocket's retry delay,
  which has no `retry:`, and on a run where nothing opens.
- **Built:** each phase row counts, under `streams`:
  - `opened`, with `open_ms`: streams that opened;
  - `refused`: an SSE answer that is neither 200 nor a 5xx, or a 200 that is not
    `text/event-stream`, compared case-insensitively and without its parameters, as
    `EventSource` gives up on one (R-1, R-36); a WebSocket closed with 1008
    before it answered the ping; an upgrade answered with a status that is neither 101 nor a
    5xx. That subscriber stays closed;
  - `errors`: a transport failure before the stream opened; an SSE 5xx, or an upgrade
    answered with one, since a balancer's 502 or 503 is passing (R-11, the maintainer's
    decision); a 101 that does not complete the handshake (R-17); another close before the
    ping's answer. Retried;
  - `draining`: SSE 200 with `X-Error-Code: realtime_draining`; WebSocket 1012 before the
    ping's answer. Retried;
  - `ended`: an open stream the server ended, the network cut or that stayed silent for
    `idle_s` (an SSE end of stream or a broken read (R-5), any WebSocket close, 1012 from a
    drain step and 1008 from an expired credential included; D-269), reopened with its
    resume. The kit sends no `realtime.reauth`.

  A reopen waits the stream's last `retry:`, or one second, doubled for each failure in a
  row up to 30 s, then jittered by a factor from 0.5 to 1.5 drawn from the run's own seeded
  stream, and never less than 50 ms; an open resets the doubling, and it stops at 32
  doublings, before the power could overflow (R-8, R-15, R-27). `retry:` takes ASCII digits
  only (R-8). "Failed opens" are `refused` plus `errors`. The streams open in batches of
  `batch`; a batch stops waiting once each of its streams has opened, been refused or failed
  once, and after `timeout_s` at most (R-15). With no stream open after the last batch, and
  again after the replay's quiet (D-268), the run waits one `timeout_s` for one to open or for
  all to be refused: a stream that opened may have dropped since (R-34). With none open then,
  it stops before its first write, a finished run (row 36), with `stopped: {"phase":
  "steady", "reason": "no_stream"}`.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** `ASSUMED` — a WebSocket is open once its first ping is
  answered. A refused stream (a 4xx, SSE or upgrade; a 200 that is not an event stream;
  WebSocket 1008 before that ping) stays closed. Draining answers, errors (transport
  failures, 5xx answers, broken handshakes) and open streams that end are reopened after the
  server's `retry:` or one second, doubled per failure in a row up to 30 s and jittered. A run
  with no stream open `timeout_s` after its opening, or after the replay's quiet, stops before
  its first write as `no_stream`.

## D-258 — A key closes `timeout_s` after its write's answer: missing, gap or late

- **Touches:** §5.7 ("A key unseen after `timeout_s` is `missing`"; "gaps, keys written while
  the stream was down that never arrived"), row 20.
- **RFC said:** as quoted, gaps under the storm.
- **Found:** silent on when `timeout_s` starts, on what a frame after it is, on how "down" is
  decided, and on which subscribers a write expects. Keeping every key until the run ends
  would hold subscribers × writes entries.
- **Built:** a write's expected subscribers are fixed at its answer: those that had opened
  before its send, are not refused, and are in its audience. `timeout_s` after the answer the
  key is due to close, and it closes at the next answer or the next frame, whichever comes
  first (R-12): an expected subscriber that has not received it counts a `gap` when it held
  no open stream at the write's send, and `missing` otherwise. Gaps count in every phase, a
  stream a drain ended included, not only in the storm. A closed key keeps the subscribers it
  never reached: one of them receiving it later counts once as `late`, in the write's phase
  like its `missing` and `gaps` (R-2, R-18), and any other frame for a closed key counts
  nowhere. A closed key is let go ten `timeout_s` after it closes; a frame for it then counts
  nowhere, as other traffic's frames do (R-19). The expected and the received subscribers
  are bit sets, and an audience is the union of per-principal bit sets, so a write costs a
  few big-integer operations rather than a scan of every subscriber (R-4). One key per
  write: a repeated key is expected once.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** `ASSUMED` — a write expects the subscribers in its audience
  that opened before its send; `timeout_s` after its answer each that has not received it is a
  `gap` if it was down at the send and `missing` otherwise; a frame for a key a subscriber
  missed, arriving within ten `timeout_s` of that, counts once as `late`; every count of a
  write goes in its phase's row.

## D-259 — A frame that beats its write's answer waits for the answer to name its key

- **Touches:** row 20 (`key_of(response)`), §5.7 (answer → delivery "can be negative").
- **Found:** the key comes from the answer, so a frame that arrives first matches no known
  write yet. It is common, not an edge: against forze's routes served in process, more than
  half of the steady deliveries beat their answer.
- **Built:** such a frame is held under its key with its arrival time and repeats. The answer
  resolves it: timed (a negative answer → delivery), its repeats counted as duplicates, and
  dropped if its subscriber is not expected. A held frame no answer claims is let go after the
  request timeout plus one second. A frame that arrives before the first write is not held:
  it can only replay earlier traffic, as every first open does with the retained mailbox
  (D-263, R-3).
- **Class:** `discovery`.

## D-260 — Two phases, one row each, written once their keys close

- **Touches:** §5.7 ("Recorded: open time p50/p95, failed opens and open streams"; the storm's
  records), §5.9 ("one row per step, window or phase"), §5.10.
- **RFC said:** what is recorded, not in which rows.
- **Built:** a `steady` phase of `duration_s`, then a `storm` phase of `duration_s` whose drop
  happens at its start; the writes run across the boundary. Each phase writes one row,
  `"kind": "phase"`: the writes' step fields (`calls`, `goodput_rps`, `ms`, `outcomes`,
  `client`, `scenarios`, …), `streams` (D-257, and the opening in the steady row) and
  `delivery` (`expected`, `delivered`, `share`, `duplicates`, `missing`, `gaps`, `late`,
  `replayed`, `send_ms`, `answer_ms`, `answer_negative`). Rows are written when the writes
  have stopped and every key has closed, since a steady key can close during the storm.
  `open_ms` carries every quantile, not p50 and p95 only. The client report is the probe's,
  so `client.saturated` is the flag §5.7 asks for when `share` is below 1. The summary keeps
  its keys, the knee's `null`. A principal whose samples run out ends the phase as in a ramp
  (row 46): the row says `cut_short`, and the run stops.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** `ASSUMED` — a realtime run writes a `steady` and a `storm`
  row, `"kind": "phase"`, each with the writes' step fields, `streams` and `delivery`, once
  the phase's keys have closed; the storm drops every stream at the start of its phase.

## D-261 — `replayed` and `back_in_s`, as a client can see them

- **Touches:** §5.7 ("time until all streams are back (`back_in_s`); frames replayed").
- **Found:** no frame says it was replayed, and the client cannot see where a replay ends and
  the live leg begins.
- **Built:** `replayed` counts the frames a reopened stream received for writes sent before
  it reopened, its duplicates included, in the row of the write's phase, as every count of a
  write is (R-18). Only matched frames count: other traffic's replay has no write to compare
  with. `back_in_s` runs from the drop to the last stream's reopen, and is
  `null` while any stream that was dropped is still away; `back` counts those that returned.
  Both cover the streams that had opened before the drop: one still retrying its first open
  is restarted too, but was never dropped (R-6).
  The drop closes each connection without a close frame, as a network failure would.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** `ASSUMED` — `replayed` counts frames a reopened stream
  received for writes sent before it reopened; `back_in_s` runs from the drop until the last
  stream is back, `null` while one is away.

## D-262 — `resume=False` stands for a live-only route

- **Touches:** §5.7 ("A live-only route ignores `Last-Event-ID` … the storm records `resume:
  "none"`"), row 21.
- **Found:** a client cannot tell a live-only SSE route from a durable one: both answer 200
  with an event stream, and a frame with no `id:` is also what a durable route sends for an
  ephemeral signal.
- **Built:** the plan says so: `Realtime(resume=False)` sends no id on a reopen and the storm
  records `resume: "none"`. With the default `resume=True` the row records `"last_event_id"`,
  and `resumed` counts the streams that had a durable id to send. The WebSocket route has no
  live-only mode; `resume=False` there replays from the stored cursor.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** `ASSUMED` — the plan declares a live-only route with
  `resume=False`, which sends no id and records `resume: "none"`; `resumed` counts streams
  that sent one.

## D-263 — The kit never acks, and gives each subscriber a `device_id`

- **Touches:** §5.7 ("with `device_id` per subscriber"), §5.11 (the kit and shared
  environments).
- **RFC said:** a `device_id` per subscriber; silent on acks.
- **Built:** the kit never acks, by `POST …/ack` or `realtime.ack`: an ack moves a device's
  cursor and lets the trim delete mailbox entries, a write to a shared environment the plan
  never declared. So every first open, and a stream reopened with no id, replays from the
  stored cursor, which for a device that never acked is the retained mailbox, up to 1000
  entries a principal (R-3); D-268 keeps the first opens' replay out of the measurement.
  Each subscriber sends `device_id=forze-load-<n>`. forze's SSE route reads it. Its WebSocket
  route keys the cursor by the `WsConnection.client` the app's resolver returns, which
  `build_ws_connection_resolver` fills from `device_id`; a hand-written resolver must do the
  same, or a principal's subscribers share one cursor. `Realtime`'s docstring and the docs
  page say so (R-35).
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** `ASSUMED` — a realtime run never acks, so it moves no cursor
  and trims nothing; each subscriber sends its own `device_id`.

## D-264 — `compare` does not read realtime rows

- **Touches:** §5.9 (`compare` matches rows "by `kind` plus `workers` or `rate` or `window`"),
  row 28.
- **Found:** silent on phases. A delivery gate needs its own metrics (send → delivery, share,
  gaps), and P4 was reworking `compare`'s row matching for windows at the same time.
- **Built:** nothing. `read_run` keeps step rows, and since P4 window rows, never phase rows,
  so two realtime files compare no row: the report warns that nothing was compared, and
  `--fail-on` is refused as `load_compare_empty` (row 53). The docs say so.
- **Class:** `spec-gap` (phasing).
- **Proposed row (RFC 0084):** `ASSUMED` — `compare` reads step and window rows only;
  comparing realtime phase rows is demand-gated.

## D-265 — The meta line leaves out a realtime profile's path, topics and callables

- **Touches:** row 15 (output holds no ids; `target` keeps scheme, host and port only), §5.9.
- **Found:** the meta line records the profile with `attrs.asdict`. A realtime profile holds
  callables, which JSON cannot carry, and a stream path or a topic can name a tenant or a
  record (`/tenants/123/realtime/sse`, `order:42`), as a base path can.
- **Built:** the profile is recorded through a filter that drops callables and fields marked
  `recorded: False`, which `Realtime.path` and `Realtime.topics` are. Row 15 holds.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** `ASSUMED` — the meta line records a realtime profile's numbers,
  not its path, topics or callables.

## D-266 — The realtime wire names are pinned

- **Touches:** §5.2, §6 ("wire-name constants pinned"), row 31, D-243.
- **Built:** `forze_load.realtime` restates `Last-Event-ID`, `X-Error-Code`,
  `realtime_draining`, 1012 and 1008. `test_load_wire_names.py` pins them to `sse.py`'s
  `LAST_EVENT_ID_HEADER`, `forze_fastapi.exceptions.ERROR_CODE_HEADER`, core's
  `REALTIME_DRAINING_CODE` and `ws.py`'s two close codes. The query names `device_id`,
  `topics` and `last_event_id` are literals in the routes, with no constant to pin; the
  integration test sends them to forze's own routes, but would not catch every rename.
- **Class:** `spec-gap`.

## D-267 — P3 amends the unreleased `forze_load` changelog entry

- **Touches:** §7 ("A `CHANGELOG.md` `Added` entry per phase").
- **Built:** `Realtime` is folded into the `forze_load` entry P1 added and P2 amended, which is
  still unreleased, as D-246 did and the maintainer accepted. The entry stays within the
  house's 320 characters, so its saturated-client clause gave way.
- **Class:** `drift`.

## D-268 — The first write waits for the first opens' replay to go quiet

- **Touches:** §5.7 ("Streams are opened in batches"; "A write scenario runs at a set rate"),
  D-259, D-263.
- **Found (R-13):** a stream counted as open at its SSE headers or first pong, and the writes
  began straight after. Since the kit never acks (D-263), each first open replays the
  principal's retained mailbox: with 200 subscribers about 200,000 frames in the steady
  phase's first seconds, which fill the readers and the hub's 256-slot queues. The server
  then drops live frames, so the run reports `missing` that the kit caused, and inflated
  `send_ms`.
- **Built:** after the opening, the run waits until no frame has arrived for 0.25 s, and
  `timeout_s` at most, before its first write. Frames before the first write are not held
  (D-259).
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** `ASSUMED` — the first write waits until the streams have been
  quiet for 0.25 s, `timeout_s` at most, so the first opens' replay of the retained mailbox
  is not measured.

## D-269 — A stream silent for `idle_s` is cut and reopened

- **Touches:** §5.3 ("a separate client for streams"), §5.7 ("open streams"), D-257.
- **Found (R-22):** the stream client had no read timeout, so a half-open stream stayed "up"
  and its subscriber counted every later key as `missing`. forze's SSE route heartbeats: a
  `: keepalive` comment every `keepalive_interval`, 15 s by default (`sse.py:550`, `:498`).
  Its WebSocket route leaves keepalive to the ASGI server's ping (`ws.py:19-21`): 20 s in
  uvicorn (`ws_ping_interval`), and none at all in a server configured without one.
- **Built:** `Realtime.idle_s`, 60 s by default, four times the SSE keepalive and three times
  uvicorn's ping, bounds the wait for a byte: the stream client's read timeout bounds the
  wait for headers, and the SSE and WebSocket readers bound each read. An open stream silent
  that long counts `ended` and reopens with its resume. One that has not opened yet counts
  under `errors`. `None` turns the bound off, for a server that sends no heartbeat.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** `ASSUMED` — a stream silent for `idle_s` (60 s by default,
  above forze's 15 s SSE keepalive and uvicorn's 20 s WebSocket ping) is cut and reopened;
  `None` turns it off.

## D-269a — A credential refresh outlives a caller cancelled mid-flight

- **Touches:** row 10 (no refresh token is ever presented twice), row 38, D-228.
- **Found (R-20):** the storm cancels every subscriber task. One cancelled inside
  `PasswordSession._renew`, after the server rotated the refresh token but before the new one
  was stored, left the old token in place; the next refresh presented it, which forze counts
  as reuse, and revoked the family. A ramp's end cancels its workers the same way.
- **Built:** `PasswordSession.headers` runs the sign-in or refresh under `asyncio.shield`, so
  it finishes and stores its tokens even when the caller is gone. The session keeps those
  tasks, a failed one until it is read, and the run awaits them through the session's
  `settle` before closing its clients, on every exit: a finished run raises their failure, and
  a run that already failed or was cancelled keeps its own (R-32). Row 10 holds.
- **Class:** `spec-gap`.

## Review findings — 2026-11-06

Fresh-eyes review of `6b5f23939`. R-1 was found while the review ran, and the review raised it
too. Every fix has a test, run against the code without the fix, that fails there; R-7's and
R-8's reproduce what the review reproduced.

| # | Severity | Finding | Status |
|---|---|---|---|
| R-1 | Bug | An SSE 200 that was not an event stream, a wrong path answering JSON say, counted as open, reopened every second and never reached `no_stream` | Fixed in `25b30b058`: refused, as `EventSource` refuses it (D-257) |
| R-2 | Bug | `late` counted every frame for a closed key: duplicates and re-sends to streams that had it, and streams the write never expected | Fixed in `25b30b058`: a closed key keeps the subscribers it missed, and a late frame counts once, only there (D-258) |
| R-3 | Risk | The kit never acks, so every first open replays the retained mailbox; each of those frames was held for up to the request timeout plus a second | Fixed in `25b30b058`: frames before the first write are not held (D-259); the docs say first opens replay (D-263) |
| R-4 | Risk | Each answer scanned every subscriber and built a set of them, about 0.8 MB at 10,000 subscribers, kept per live write | Fixed in `25b30b058`: expected and received subscribers are bit sets, and an audience a union of per-principal bit sets (D-258) |
| R-5 | Bug | An open SSE stream that broke mid-read counted as `errors` and ignored its `retry:`, while the same break on a WebSocket counted as `ended` | Fixed in `25b30b058`: `ended` on both (D-257) |
| R-6 | Bug | A stream still retrying its first open when the storm dropped the rest kept `back_in_s` at `null`, and its first open counted as back | Fixed in `25b30b058`: `back` and `back_in_s` cover streams that had opened (D-261) |
| R-7 | Bug | A pong between two fragments of a WebSocket message dropped the fragments before it | Fixed in `25b30b058`: fragments are kept across calls (D-255) |
| R-8 | Risk | `retry: ²` passed `str.isdigit` and failed the run in `int`; `retry: 0` reopened with no floor; an event-stream line had no length cap | Fixed in `25b30b058`: ASCII digits only, a 50 ms floor, and a 16 MiB line breaks the stream (D-255, D-257) |
| R-9 | Test | The test that other traffic's frames are let go passed whether they were or not | Fixed in `25b30b058`: the holding and `late` accounting are tested on the run directly |
| R-10 | Docs | The docs said a frame's JSON is decoded only when `match` reads `data`, which holds on SSE only | Fixed in `25b30b058`: the docs and `Frame` say so |

## Review findings — 2026-11-06 (independent review)

An independent review of `6eee4046d`, with its probe scripts. R-11 is the maintainer's
decision, not a finding. Each fix in `0d4f4a604` has a test that was run against the code without
the fix and failed there; R-23 and R-24 change no behaviour.

| # | Severity | Finding | Status |
|---|---|---|---|
| R-11 | Decision | A 5xx refused its subscriber for the rest of the run, so a balancer's passing 503 during a storm closed streams for good | Changed in `0d4f4a604`: an SSE 5xx, and an upgrade answered with one, count under `errors` and retry; only a 4xx refuses (D-257) |
| R-12 | Bug | Keys closed only when a later write answered or at the end, so with writes failing in transport, or slower than one per `timeout_s`, a frame 20 s late counted as delivered | Fixed in `0d4f4a604`: each frame first closes the keys that are due (D-258) |
| R-13 | Risk | Writes began as soon as the streams opened, while every first open replayed the retained mailbox, up to 1,000 frames a stream | Fixed in `0d4f4a604`: the first write waits for 0.25 s without a frame, `timeout_s` at most (D-268) |
| R-14 | Bug | Control frames were not validated: a ping over 255 bytes raised outside the guard and failed the run, one of 126 to 255 bytes got a malformed pong, and a fragmented ping was accepted | Fixed in `0d4f4a604`: a control frame that is fragmented or over 125 bytes closes the socket with 1002 (D-255) |
| R-15 | Risk | Reopens waited a fixed second, so streams came back in lockstep after a storm or a drain; a stream that only failed held its batch for the whole `timeout_s` (10,000 streams in batches of 50: about 33 minutes before `no_stream`) | Fixed in `0d4f4a604`: jitter from 0.5 to 1.5, doubling per failure in a row up to 30 s, and a batch stops waiting on streams that failed (D-257) |
| R-16 | Risk | A WebSocket message across fragments, and an SSE event across `data:` lines, had no size cap | Fixed in `0d4f4a604`: 16 MiB; a WebSocket closes with 1009, an event stream breaks and reopens (D-255) |
| R-17 | Risk | RFC 6455 MUSTs were skipped: the handshake's accept and headers, the close echo, masked server frames, reserved bits, UTF-8 | Fixed in `0d4f4a604`: each is checked, a bad 101 is an error and a violation closes with 1002 or 1007 (D-255, D-257) |
| R-18 | Bug | `late` and `replayed` counted in the current phase while `missing` and `duplicates` counted in the write's, so a steady key arriving in the storm showed as storm `late` | Fixed in `0d4f4a604`: both count in the write's phase (D-258, D-261) |
| R-19 | Risk | Closed keys were never let go, one entry per write for the whole run | Fixed in `0d4f4a604`: kept ten `timeout_s` after closing, then let go; a frame for one counts nowhere (D-258) |
| R-20 | Bug | The storm could cancel a subscriber inside a refresh the server had already rotated, so the next refresh reused the old token and revoked the family | Fixed in `0d4f4a604`: the refresh is shielded (D-269a) |
| R-21 | Bug | A leading UTF-8 byte-order mark, which the event-stream format says to drop, was kept | Fixed in `0d4f4a604`: dropped, split across chunks or not (D-255) |
| R-22 | Risk | Streams had no read timeout, so a half-open one stayed "up" forever | Fixed in `0d4f4a604`: `idle_s`, 60 s by default (D-269) |
| R-23 | Docs | `_HOLD_S`'s docstring sat under `_MIN_RETRY_S` | Fixed in `0d4f4a604` |
| R-24 | Test | Three timing-sensitive tests: other traffic's frames with a 20 ms request timeout, a frame that had 30 ms to beat its answer, and an integration drain ended by a wall-clock timer | Fixed in `0d4f4a604`: a 0.5 s timeout, a fake that holds the answer until its frames are read, and an app that ends the drain itself after N draining answers. The realtime unit file passed three runs in a row |

## Review findings — 2026-11-06 (PR #873)

CodeRabbit's review of PR #873 and one CodeQL alert, with the maintainer's own find in R-27.
R-25 to R-29 were fixed by the maintainer's commits; each fix in `91ae47db9` has a test that
was run against the code without it and failed there.

| # | Severity | Finding | Status |
|---|---|---|---|
| R-25 | Refuted | CodeQL read the WebSocket handshake's `key` variable as a credential sent in clear: it is the RFC 6455 nonce | Renamed `nonce` in `7a24a2618`; no behaviour change |
| R-26 | Bug | `Realtime(rate=True)` or `idle_s=True` passed the positive-number check as 1 | Fixed in `9b55f54a6`: refused, as `subscribers` and `batch` already were (D-253) |
| R-27 | Bug | The backoff raised 2.0 to the failure count before capping it, which overflows past 1,024 failures in a row and fails the run | Fixed in `9b55f54a6`: at most 32 doublings (D-257) |
| R-28 | Bug | The 16 MiB line limit checked only the remainder still open after a chunk, and event data counted characters, not bytes | Fixed in `7b726164f`: every completed line is checked, and data counts UTF-8 bytes (D-255) |
| R-29 | Bug | A continuation with no message open, a new data frame inside a fragmented one, and a close with a one-byte status were accepted | Fixed in `7b726164f`: each closes with 1002 (D-255) |
| R-30 | Docs | The package docstring had a WebSocket resume from `Last-Event-ID`; it sends the `last_event_id` query parameter | Fixed in `91ae47db9`; the docs page already said so |
| R-31 | Bug | A `retry:` too large to convert, past Python's integer-digit limit or a float's range, raised and failed the run | Fixed in `91ae47db9`: ignored, and the last hint stands (D-255) |
| R-32 | Bug | A shielded sign-in or refresh (D-269a) could still be running when the run closed its client, so a failure in it was never reported | Fixed in `91ae47db9`: the run awaits it on every exit and raises its failure unless the run failed first (D-269a) |
| R-33 | Bug | `Profile` names `Realtime`, imported only for type checking, so evaluating the alias raised `NameError` | Fixed in `91ae47db9`: the principal assignment moved to `plan.py`, so `engine.py` imports `Realtime` at runtime with no cycle |
| R-34 | Bug | Streams that all opened and then dropped let the writes begin with no subscriber | Fixed in `91ae47db9`: a stream must be open when the writes begin, checked after the opening and again after the replay's quiet (D-257) |
| R-35 | Docs | A hand-written WebSocket resolver that ignores `device_id` makes a principal's subscribers share one stored cursor | Documented in `91ae47db9`, in `Realtime`'s docstring and the docs page (D-263) |
| R-36 | Bug | `Text/Event-Stream; charset=utf-8` was refused | Fixed in `91ae47db9`: the media type is compared case-insensitively, without its parameters (D-257) |
| R-37 | Bug | An id-only event-stream block did not move the resume id, and an empty `id:` did not clear it | Fixed in `91ae47db9`: each dispatch sets the id from the last `id:`, data or not, and it outlives a connection (D-255) |

## Decision-row outcomes — 2026-11-06 (RFC 0084 P3)

The maintainer accepted D-253, D-254, D-255, D-256 with D-257, D-258, D-260, D-261, D-262,
D-263, D-264, D-265, D-268 and D-269 as proposed, now RFC 0084 §11 rows 54 to 66. Row 57, from
D-257, extends row 21 to errors and 5xx answers. The drift D-267 is accepted as a departure
from §7, without a row. D-259, D-266 and D-269a proposed no row. Comparing realtime phase rows
(row 63) is demand-gated.

| RFC | Row | Outcome | Grade | Decision | From |
|---|---|---|---|---|---|
| 0084 | 54 | Accepted | `ASSUMED` | A realtime run is `run(plan, Realtime(...))`, from Python only | D-253 |
| 0084 | 55 | Accepted | `ASSUMED` | Writes are open-model arrivals at `rate` over the writers' mixes | D-254 |
| 0084 | 56 | Accepted | `ASSUMED` | The WebSocket transport is a minimal read-only RFC 6455 client over httpx | D-255 |
| 0084 | 57 | Accepted, **extends row 21** | `ASSUMED` | A 4xx refuses a stream; errors and 5xx reopen with jittered backoff; no open stream stops the run as `no_stream` | D-256, D-257 |
| 0084 | 58 | Accepted | `ASSUMED` | A key closes `timeout_s` after its answer as missing or gap; a later frame counts once as late | D-258 |
| 0084 | 59 | Accepted | `ASSUMED` | A `steady` phase row and, unless `storm=False`, a `storm` one, written once their keys close | D-260 |
| 0084 | 60 | Accepted | `ASSUMED` | `replayed` and `back_in_s` as a client can see them | D-261 |
| 0084 | 61 | Accepted | `ASSUMED` | `resume=False` declares a live-only route | D-262 |
| 0084 | 62 | Accepted | `ASSUMED` | The kit never acks; each subscriber sends its own `device_id` | D-263 |
| 0084 | 63 | Accepted | `ASSUMED` | `compare` reads step and window rows only; realtime rows are demand-gated | D-264 |
| 0084 | 64 | Accepted | `ASSUMED` | The meta line leaves out a realtime profile's path, topics and callables | D-265 |
| 0084 | 65 | Accepted | `ASSUMED` | The first write waits for the first opens' replay to go quiet | D-268 |
| 0084 | 66 | Accepted | `ASSUMED` | A stream silent for `idle_s` is cut and reopened | D-269 |

---

# Unit 24 · RFC 0084 P4 — the soak

Branch `feat/load-soak` (PR #872), cut from `main` at `bad754b62` and rebased onto
`6706f8444` (#869). RFC 0084 P4 per §12: the soak, the `/metrics` parser, the one-process rule
(row 22) and drift (row 26), with the §6 Drift and Parsers tests, the §7 docs and the
changelog (§5.8, §5.9). The gates hold on `main`: RFC 0083
P1 (#846, the union scrape) and P2 (Unit 22, the collector recipe) shipped, the process gauges
of row 24 shipped (#854), and row 25's gauges landed as D-270 lists them. Not built: P3
(realtime subscribers), which another branch builds at the same time, and with it §5.8's
optional subscribers (D-280). Rows 1–21, 23 and 27–41 hold as written or do not apply to P4.
Row 22 holds, and D-274 settles the detection rule §10 left to RFC 0083's shape. Rows 24 and
25 hold, as D-270 records. Row 26 is refined by D-271, D-276 and D-277, row 28 by D-279. Unit
21's proposed rows are unanswered; this unit builds as if each is accepted as proposed.

**Drift count: 3.** Sixteen entries, D-270 to D-285: three `drift` (D-275, D-281, D-282),
twelve `spec-gap`, one `discovery`. The drifts depart from §5.2's CLI sketch and from §7's page
and changelog wording, not from a decision row. A review of the branch raised eight findings,
and PR #872's reviews eleven more, all fixed; the two tables at the end record each. The
first round amended D-272, D-275, D-276 and D-278 and added D-283 and D-284; the second
amended D-272 to D-276, D-278, D-279 and D-284 and added D-285, which a follow-up amended.

**Where each item lives.** The parser, the scrape, the per-series points, the one-process rule
and the fit in [`forze_load/soak.py`](../src/forze_load/soak.py); the `Soak` profile and the
window loop in [`engine.py`](../src/forze_load/engine.py) (`Soak`, `_soak` and
`_window_row`; the ramps' `_Run.step`, `_ramp`, `_closed` and `_open` are as on `main`);
`LoadPlan.metrics` in
[`plan.py`](../src/forze_load/plan.py); window rows in `compare` and `summarize` in
[`report.py`](../src/forze_load/report.py); `--soak-s` and `--window-s` in
[`forze_cli/load.py`](../src/forze_cli/load.py). `forze_load` still imports only `forze`
core and `httpx`, and the parser is the standard library's `re`, `statistics` and `math`: no
dependency is added. The tests are
[`test_load_soak.py`](../tests/unit/test_forze_load/test_load_soak.py), the wire-name pins
in `test_load_wire_names.py`, and a `TestSoak` class in `test_load_command.py`. Sixteen
sabotages each failed them: counters fitted raw, the capacity exemption removed, the
one-process rule removed, the last-quarter test removed, warm-up windows fitted, warm-up
windows gated by `compare`, label values left escaped, union points stamped at the scrape, a
re-read snapshot kept, `sparse` removed, only transport errors caught, a value's text left
in the error, the stop rule applied to warm-up windows, `server.attribution` left out of the
meta line, `--window-s` accepted without `--soak-s`, and the CLI's warning removed. The
second round adds twelve: `inconclusive` removed, rounded `t_s` fitted, a cut-short window
fitted, timestamps unchecked, any escape read, a value's token in the error, a gap for the
scrape between windows, run-file flags unchecked, the "not evaluated" line removed, the
interleaved warning reworded, and the previous round's engine run against the back-to-back
and arrival-schedule tests. The follow-up adds five: sends left running after the last
boundary, windows waiting for their scrapes, a stop that does not halt sends, and the
previous engine against the last-boundary and slow-scrape tests.

## D-270 — Row 24's and row 25's gauges, as `main` has them

- **Touches:** row 24 (`ASSUMED`), row 25 (`ASSUMED`), §3.6, §12 ("whichever missing gauges
  (row 25) have landed").
- **RFC said:** row 25's missing gauges are "connection pool checked-out and idle per
  backend, SSE/WS hub subscribers and dropped, mailbox depth, bulkhead in-use", each its own
  change; row 24's process gauges come from `/proc/self/statm` and `time.process_time`
  through a new `instrument_process`.
- **Found, on `main` at `bad754b62`:**
  - **Connection pools, exist.** `forze.connection_pool.in_use`, `.idle`, `.max` and
    `.waiting`, labelled `forze.client`, from `instrument_connection_pools`: Postgres (#853),
    Redis and MongoDB (#864). `max` is absent for a pool without a cap, and `waiting` where
    the driver does not expose it. A routed client's per-tenant pools are not exported; only
    the tenant pool cache is (`forze.tenancy.pool.size` / `.capacity`).
  - **Outbound HTTP, in flight only.** `forze.http.client.in_flight` from
    `instrument_http_clients` (#864); httpx's own pool is not exported, so there is no idle
    count for HTTP.
  - **Hub subscribers and drops, exist.** `forze.realtime.hub.subscribers` (an up-down
    counter, rendered as a gauge) and `forze.realtime.hub.dropped` (a counter), from
    `instrument_realtime_hub` (#856).
  - **Mailbox depth, does not exist.** The mailbox exports per-spec counters, `stored`,
    `replayed`, `trimmed`, `acked` and `overflowed` (#866 made them per spec), and the
    `forze.realtime.mailbox.replay_size` histogram, the unacked backlog read at each connect
    (#856). Nothing reports how many entries a mailbox holds.
  - **Bulkhead in use, exists.** `forze.resilience.bulkhead.in_use`, with
    `forze.resilience.bulkhead.limit` now exported for a fixed cap too (#855).
  - **Process gauges, exist, under OpenTelemetry's names.** `instrument_process` (#854)
    exports `process.cpu.time` (a counter labelled `cpu.mode`, from `os.times`) and
    `process.memory.usage` (resident memory from `/proc/self/statm`, Linux only), rendered
    `process_cpu_time_seconds_total` and `process_memory_usage_bytes`. They are not `forze_*`
    families.
- **Built:** the soak reads whatever the route serves; no gauge is special-cased beyond the
  capacity pairs (D-277). The process gauges are kept by name beside the `forze_*` families,
  pinned to core's constants; prometheus_client's own `process_*` collectors, which carry no
  instance label (RFC 0083 §3), are not. Mailbox growth is visible only through the counters'
  rates and is not watched as a depth.
- **Class:** `discovery`. What landed could only be read once the prerequisite changes had.
- **Proposed row (RFC 0084):** none.

## D-271 — What the soak fits: forze's series and the process gauges, not histograms

- **Touches:** §5.8 ("keeps `forze_*` families plus the process gauges of row 24"), row 26.
- **RFC said:** keep those families; difference a counter into a rate before the fit. Silent
  on histograms, summaries and the union route's own gauge.
- **Found:** a histogram's `_bucket`, `_count` and `_sum` are cumulative per bucket; fitting
  each bucket's rate is noise, and a mean needs two series. `_created` samples are
  timestamps. `forze_metrics_snapshot_age_seconds`, which RFC 0083's union adds per worker,
  is a `forze_*` gauge that saws between zero and the snapshot interval and describes the
  scrape, not the app.
- **Built:** histogram and summary families, `_created` samples and the age gauge are not
  kept; an untyped series is fitted as a gauge, as Prometheus reads it. Rows carry only the
  kept series. So `replay_size`, the nearest thing to a mailbox depth (D-270), is not fitted.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** `ASSUMED` — the soak fits the `forze_*` gauges and counters
  and `instrument_process`'s two series; histogram and summary families, `_created` samples
  and the union route's snapshot-age gauge are not fitted.

## D-272 — The scrape is `LoadPlan.metrics`, read without a credential, checked before sign-in

- **Touches:** §5.8 ("In each window the kit scrapes `/metrics`"), row 23 (`ASSUMED`), D-231,
  D-233.
- **RFC said:** the kit scrapes `/metrics` each window. Silent on where a plan names the
  route, whether the request carries a credential, and what a failed scrape does.
- **Built:**
  - `LoadPlan.metrics: str | None = "/metrics"`, a path on the target, refused unless a path
    (`load_plan_invalid`), and read through the credential client with no credential, as the
    OpenAPI document is (D-233). The target guard (D-231) keeps it on the plan's origin, so
    a route on another port, or a collector's endpoint (Unit 22), is not reachable;
  - the first scrape runs after operations resolve and before anyone signs in. A failure
    (any `httpx` error, a body that cannot be decoded included; a status other than 200; text
    the parser refuses) stops the run as `load_metrics_unavailable` (exit 2) before a file is
    written. It is also the counters' baseline;
  - the reason a scrape failed is `request failed (<error class>)`, `answered <status>`, or
    the parser's `line <n> is not Prometheus text: <what is wrong>`, and never repeats text
    from the body, a metric name included, so a token a misrouted answer carries reaches
    neither the file nor the CLI;
  - `metrics=None` runs a soak on client numbers only; ramps never read the field;
  - a scrape runs as each window ends, beside the next window (D-285), within `timeout_s`;
    one that fails is recorded as the row's `server: {"error": ...}`, and the soak goes on;
    the next scrape's counter rates span both windows.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** `ASSUMED` — a soak scrapes `LoadPlan.metrics`, a path on the
  target, without a credential: once before sign-in, where a route that cannot be read stops
  the run, and after every window, where a failed scrape is recorded and the soak goes on;
  `None` soaks on client numbers only.

## D-273 — The parser is strict per scrape, and a series key drops empty labels

- **Touches:** §5.8 ("A small stdlib parser covers the text format"), §6 ("The Prometheus
  text subset").
- **Found:** "the text format" leaves open what a malformed line does and what a series'
  identity is. The exporter writes `otel_scope_schema_url=""` and `otel_scope_version=""` on
  every series.
- **Built:** `parse_metrics` reads text format 0.0.4: `# HELP`, `# TYPE` and free comments,
  labels with the `\\`, `\"` and `\n` escapes and no other (an unknown escape refuses the
  scrape, since reading it as its character could merge two series), a trailing comma, `NaN`
  and `±Inf`, and an optional timestamp, which must be a signed 64-bit integer and is then
  ignored. A histogram's samples take their family's type by suffix. A malformed sample line
  refuses the whole scrape, as Prometheus refuses it; the error gives the line's number and
  what is wrong, never text from the line (R-15). The
  request asks for `text/plain`; OpenMetrics is not read. A series key is
  `name{label="value",…}` with labels sorted and those with an empty value dropped, which
  Prometheus reads as absent. Tested on the real exporter's output through a plain
  `PrometheusMetricReader` and through `worker_metrics_reader()`, and on prometheus_client's
  untyped families and `_created` samples.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** none.

## D-274 — The one-process rule is per series, across RFC 0083's two shapes

- **Touches:** row 22 (`LOCKED`), which holds; §5.8; §10 ("Settle row 22's detection rule
  when 0083 is decided").
- **RFC said:** the kit records the scraped `service.instance.id`; if consecutive scrapes
  name different instances, every gauge series is marked `interleaved` and no drift is
  computed. §10 left the rule open until RFC 0083's shape was known.
- **Found:** RFC 0083 shipped. A single-process route puts the instance only on
  `target_info`. The union route puts `service_instance_id` on every series and lists every
  worker's `target_info` in one scrape, so every union scrape names several instances while
  each series comes from one process. An app without `bootstrap_telemetry`'s resource may
  name none. A counter differenced across processes gives a rate that means nothing, as a
  gauge read across them does.
- **Built:** a series that carries its own `service_instance_id` comes from one process by
  construction and is fitted on its own; a restarted worker is a new series. A series
  without it belongs to whichever process answered, and is fitted only when every scrape,
  the baseline included, named exactly one and the same instance. Otherwise it is
  `interleaved` (several or different instances) or `unattributed` (none named) and is not
  fitted. Counters are marked like gauges. A single-process app that restarts mid-run is
  `interleaved` for the whole run: no fit spans the restart.
- **Class:** `spec-gap`. Row 22 holds: no drift is computed from scrapes of different
  processes, and `unattributed` keeps it closed where the scrape cannot say.
- **Proposed row (RFC 0084):** `ASSUMED` — the one-process rule is applied per series: a
  series labelled `service_instance_id` is fitted on its own; any other series is fitted only
  when every scrape named one and the same instance, and is `interleaved` or `unattributed`
  otherwise, counters included.

## D-275 — The soak's API and rows, and `--soak-s` beside P1's `--model`

- **Touches:** §5.2 (`forze load run module:plan --profile ramp|open|soak`), §5.8, §5.9 ("one
  row per step, window or phase"), row 26 ("after two warm-up windows"), D-221.
- **RFC said:** a fixed closed or open load runs for a duration, a row every `window_s`
  (default 60 s), drift after at least two warm-up windows. No profile shape or row fields.
- **Built:**
  - `Soak(duration_s, window_s=60.0, warm_windows=2, workers= | rate=, think_s, arrivals,
    stop_error_rate)`, exactly one of `workers` and `rate`, beside P1's `ClosedRamp` and
    `OpenRamp` (D-221). Windows run back to back (D-285);
  - each window writes a `kind: "window"` row: the step row's fields plus `window` (from 1),
    `warm`, `t_s` (seconds since the load started, at the window's end, rounded to the
    millisecond in the file; the fit reads the full value) and `server` (`instances` and
    `series`, counters as per-second rates). Warm-up windows are written and marked, not
    dropped;
  - `warm_windows` is at least 2, and a soak shorter than `warm_windows + 4` windows (one per
    quarter, `MIN_FIT_WINDOWS`) is refused when built; `duration_s` is rounded down to whole
    windows;
  - the summary carries `windows`, `stopped` and `drift`, and no knee;
  - the CLI adds `--soak-s SECONDS` and `--window-s` (default 60) to P1's `--model` and
    `--steps`, which must then name one value; there is no `--profile`. An option the chosen
    run does not read is a usage error (exit 2), not ignored: `--window-s` without
    `--soak-s`, and `--step-s` or `--warm-s` with it.
- **Class:** `drift`, from §5.2's CLI sketch, continuing P1's accepted departure (D-221).
- **Proposed row (RFC 0084):** `ASSUMED` — a soak is `Soak(duration_s, window_s, warm_windows
  ≥ 2, workers | rate)`, needs at least four windows past the warm-up, writes `window` rows
  with `warm`, `t_s` and `server`, and runs from the CLI as `--soak-s` with one `--steps`
  value; the CLI refuses a ramp's options beside `--soak-s`, and `--window-s` without it.

## D-276 — What the fit measures: the run's duration, quarters, and client latency

- **Touches:** row 26 (`ASSUMED`), §5.8 ("Client-side numbers and drift work everywhere").
- **RFC said:** flagged when the OLS slope times the run's duration exceeds 10 % of the
  first-quarter mean and the last quarter is above the first; the threshold does not depend
  on `window_s` or the time unit.
- **Found:** silent on what the duration is measured from, on a quarter of a count not
  divisible by four, on a zero or negative first quarter, and on which client numbers drift
  covers.
- **Built:** the duration is the last window's end, measured from the load's start, warm-up
  included; points are the windows past the warm-up, a quarter is `n // 4` of them, and the
  threshold is 10 % of the first quarter's absolute mean. From a first quarter of zero any
  rise passes it, so one late event (`[0, 0, 0, 0, 0, 0, 0, 1/60]`) would read as a leak:
  such a series is flagged only when every point of its last quarter is above zero, and is
  `sparse` otherwise, a status of its own so the reader sees it. A non-finite value and a
  counter that went down (a reset) give no point. Points whose times leave no slope (all
  at one time) are `inconclusive`, never an exception that would lose the summary (R-10).
  The client's p50, p95 and p99 are fitted by the same rule, on each window's end at full
  precision, from windows a stop did not cut short: one slow answer can dominate a partial
  window (R-16); that window's scrape still counts for the server's series. Goodput is
  recorded beside them, not fitted, since more goodput is no leak. Tested: the same flag at
  a `window_s` of 1 to 60 s over one duration, and in seconds and milliseconds.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** `ASSUMED` — the run's duration is the last window's end; a
  quarter is `n // 4` of the windows past the warm-up; the threshold is 10 % of the first
  quarter's absolute mean; from a first quarter of zero a series is flagged only when its
  whole last quarter is above zero, and is `sparse` otherwise; points that leave no slope
  are `inconclusive`; the client's p50, p95 and p99 are fitted by the same rule, on full
  precision window ends, leaving out a window a stop cut short.

## D-277 — Capacity pairs are a table, pinned to core's instruments

- **Touches:** §5.8 ("A gauge with a matching capacity gauge (`forze.cache.l1.size` against
  `.capacity`) is not flagged once it reaches capacity"), row 26.
- **Found:** "matching" has no rule the names follow: `size` against `capacity`, `in_use`
  against `max`, `in_use` against `limit`.
- **Built:** a `CAPACITY` table of the pairs `main` exports: the L1 cache's and the tenant
  pool cache's `size` against `capacity`, a connection pool's `in_use` and `idle` against
  `max`, a bulkhead's `in_use` against `limit`. The capacity must have identical labels. A
  gauge that would be flagged and reaches its capacity in any window past the warm-up is
  `at_capacity` instead. `test_load_wire_names.py` pins the table to core's constants. A
  pool with no cap exports no `max`, so its gauges keep the plain rule.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** `ASSUMED` — a gauge is exempt at capacity only against a
  listed pair at identical labels (cache and tenant pool `size`/`capacity`, connection pool
  `in_use` and `idle`/`max`, bulkhead `in_use`/`limit`), and is reported `at_capacity`.

## D-278 — A soak keeps the ramp's stop rule, window by window

- **Touches:** §5.8 (silent), §5.6's stop rule, rows 17 and 36.
- **Built:** a window past the warm-up whose 5xx, 504 and transport failures pass
  `stop_error_rate`, or that is misconfigured, ends the soak; `stopped` names the window, the
  load level and the reason. A warm-up window never stops it: a cold-start burst of 5xx is
  what a ramp's `warm_s` keeps out of its stop rule too. A window's row is read once its
  calls drain and its scrape answers, while the windows after it run (D-285), so the rule
  sees every call; a stop found then ends the window then running, which is written cut
  short, and halts the sends at once. A
  principal whose samples run out halts the soak as it halts a ramp (D-238). Drift is
  computed over the windows written, and the run exits 0.
- **Because:** a server that falls over mid-soak is the finding; hours of errors after it
  measure nothing more, and a misconfigured mix measures nothing from the start.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** `ASSUMED` — a soak stops at the first window past its warm-up
  that passes `stop_error_rate` or is misconfigured; `stopped` names the window, and drift
  covers the windows written.

## D-279 — `compare` matches windows by number and never gates on warm-up

- **Touches:** §5.9 ("matches rows by `kind` plus `workers` or `rate` or `window`"), row 28,
  D-248.
- **Built:** `read_run` reads `window` rows beside `step` rows; `compare` keys them by
  window number. A warm-up window in either run is printed with the warning
  `window=N: warm-up, not gated` and no threshold is applied, as a step cut short is not
  gated (D-248); a gate left with only such windows is refused as `load_compare_empty`.
  Drift summaries are not compared: §5.9 compares rows. A row's `warm` and `cut_short`, which
  `compare` branches on, must be booleans, or the file is refused as `load_run_file_invalid`:
  a string `"false"` is truthy and would drop a window from the gate (R-17). `summarize`
  prints the flagged series where a ramp prints its knee, and under them how many server
  series were fitted and the count left out per status, or that server drift was not
  evaluated (no metrics route, no series scraped, or none fittable); the client's line
  appears when one of its percentiles was not fitted (R-13).
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** `ASSUMED` — `compare` matches soak windows by number and never
  gates on a warm-up window.

## D-280 — No subscribers during a soak yet

- **Touches:** §5.8 ("A fixed closed or open load and optional subscribers run for a
  duration"), §12 (P3).
- **Built:** nothing. Subscribers are P3, built on another branch at the same time, so the
  soak takes none and adds no hook for them. Holding subscribers through a soak, and fitting
  `forze_realtime_hub_subscribers` against them, follows once P3 lands.
- **Class:** `spec-gap` (phasing).
- **Proposed row (RFC 0084):** none.

## D-281 — The docs page keeps its name

- **Touches:** §7 (`pages/docs/testing/load-and-soak.md`), D-223 ("P4 can rename the page
  when the soak lands").
- **Built:** the soak is a section of `pages/docs/testing/load-testing.md`, and the page's
  summary names it. The page is not renamed: P3 edits the same page at the same time, and
  `zensical.toml` and `reference/fastapi-routes.md` link it by name.
- **Class:** `drift`, from §7's page name, as D-223 already departed.

## D-282 — P4 amends the unreleased `forze_load` changelog entry

- **Touches:** §7 ("A `CHANGELOG.md` `Added` entry per phase"), D-246.
- **Built:** `Soak` is folded into the `forze_load` entry P1 added, which is still
  unreleased, as D-246 folded P2's. The entry stays within the house limit of 320
  characters by saying "resolve via OpenAPI" for P2's three names.
- **Class:** `drift`.

## D-283 — A union's points are stamped when the worker wrote its snapshot

- **Touches:** D-274, row 22 (`LOCKED`), which holds; row 26; RFC 0083 §5.3 (the union serves
  each worker's last snapshot while it is younger than `ttl`).
- **RFC said:** counters are differenced into per-second rates between windows. Silent on when
  a sample was taken.
- **Found (review R-1):** points were stamped when the scrape returned. RFC 0083's union
  serves each worker's snapshot up to its interval old, so a counter's rate moved by up to
  ±interval/Δt from window to window, and with `window_s` at or under the interval two
  scrapes read one snapshot: a rate of 0, then double. The reviewer's simulation of a steady
  100/s counter behind 10 s snapshots flagged 19 of 200 minimum-length soaks at 60 s windows
  and 46 of 200 at 15 s. A plain route adds its render time to the stamp too.
- **Built:** a point is stamped when its scrape was sent, before the route renders. A series
  labelled `service_instance_id` whose instance has a
  `forze_metrics_snapshot_age_seconds{service_instance_id=…}` sample in the same scrape (the
  union route's own gauge, `SNAPSHOT_AGE_GAUGE` rendered with a `_seconds` suffix, pinned in
  `test_load_wire_names.py`) is stamped at the write: the send time less that age. The
  route reads the age between the send and the answer, so the write lies within
  `[sent − age, answered − age]`. When that span overlaps the one the instance's previous
  new point came from (2 ms of slack, the age's resolution), the scrape read the same
  snapshot and the instance's series get no point; the row shows `null` for them. The rule
  is exact while a worker writes less often than two scrapes take. Re-run of a simulation
  with random phases, drains and latencies: 0 of 200 flagged at 60 s and at 15 s windows,
  against 1 and 95 of 200 stamped at the scrape.
- **Class:** `spec-gap`. RFC 0083 states the staleness; §5.8 did not carry it to the time axis.
- **Proposed row (RFC 0084):** `ASSUMED` — a soak's point is stamped when its scrape was sent;
  a series of a union worker is stamped at the worker's snapshot write (send time less its
  `forze_metrics_snapshot_age_seconds`), and a snapshot the previous point already read adds
  no point.

## D-284 — A first scrape that ties no series to a process warns at the start

- **Touches:** D-274, row 22 (`LOCKED`), which holds; row 36 (exit codes).
- **Found (review R-3):** a scrape that names no instance (no `service.instance.id` in the
  resource, or `target_info` disabled) and labels no series makes every server series
  `unattributed`, which the reader learned only from the summary, hours later.
- **Built:** the meta line carries `server.attribution`, read from the first scrape:
  `per_series` (every kept series names its instance), `instance` (the scrape names one),
  `interleaved` (several, with unlabelled series) or `none`. `run()` takes an `on_meta`
  callback, called once the meta line is written and before sign-in; `forze load run` uses
  it to print a warning: for `none` that no server series will be fitted, for
  `interleaved` that the unlabelled series may not be, while series labelled
  `service_instance_id` still are (R-9). It warns and does not refuse: client
  numbers and their drift still count, and the run exits 0. A pre-fork server without the
  union reads as `instance` at first, since one scrape reaches one worker; only a later
  scrape on another worker shows it.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** `ASSUMED` — the meta line records how the first scrape ties
  series to a process (`server.attribution`), and the CLI warns before load when none can be
  fitted; the soak runs.

## D-285 — Windows run back to back, the scrape beside the next one

- **Touches:** §5.8 ("A row is written every `window_s`"), §5.3 (open-model arrivals), row 26,
  D-275, D-278, D-283.
- **RFC said:** a steady load, a row every `window_s`. Silent on what happens between rows.
- **Found (PR #872 review, R-11 and R-12):** the soak ran its windows through the ramp's step
  loop. A step drains its calls, and the soak then scraped, before the next window opened:
  the load went on in between, counted in no window and unseen by the stop rule, and every
  scrape lengthened the run (six 60 s windows behind 8 s scrapes took at least 408 s). The
  open model also restarted its arrival schedule at each window with an immediate arrival,
  so `rate=0.001` with 60 s windows sent about one request a window, not one per 1,000 s.
- **Found (PR #872 follow-up, R-19):** the first version of this entry still let the
  load run past the last window while its drain and scrape finished, with nothing recording
  those calls, and a drain or scrape longer than `window_s` pushed every later boundary
  back.
- **Built:** the soak has its own loop. The load starts once. Windows close on a fixed
  schedule from the load's start, `started + n × window_s`, whatever the drains and
  scrapes take, and the next opens at the same instant, so every call counts in one window.
  A closed window's drain and its scrape start at its close and run side by side, beside
  the windows after it, each within `timeout_s`; a scrape slower than a window overlaps the
  next one, and is stamped when it is sent (D-283). A scrape is fetched without touching
  the series and recorded only when its row is written. Rows are written in window order,
  each once its own drain and scrape are done, and the stop rule is read on each as it is
  written. At the last boundary, or as soon as a row calls for a stop, the soak halts its
  sends: the closed model's workers start no new call and the arrival schedule ends, while
  the calls in flight drain into the window that sent them. A stop ends the window then
  running, which is written cut short. A soak lasts its windows plus the last drain and
  scrape. The open model keeps one arrival schedule for the whole soak. The ramps keep
  `main`'s step loop: their steps change rate, and their `warm_s` keeps the switch out of
  their numbers.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0084):** `ASSUMED` — a soak's windows run back to back on a fixed
  schedule from the load's start, with one load and one arrival schedule throughout; each
  window's drain and scrape start at its close and run beside the windows after it, and
  rows and the stop rule follow in window order; nothing is sent after the last boundary or
  once a stop is known, and calls in flight drain into their window.

## Review findings — 2026-11-06

Review of `572ecc88b`. Every fix has a test that fails without it.

| # | Severity | Finding | Status |
|---|---|---|---|
| R-1 | Risk | Points were stamped when a scrape returned, while a union serves snapshots up to an interval old, so a steady counter's rate jittered and a snapshot read twice gave 0 then double; simulated, 19/200 soaks flagged a steady counter at 60 s windows | Fixed (D-283): stamped at the send, a union worker's at its snapshot's write, and a re-read snapshot adds no point |
| R-2 | Risk | A first quarter of zero flagged one late event (`[0, …, 0, 1/60]`) | Fixed (D-276): `sparse` unless the whole last quarter is above zero |
| R-3 | Risk | A scrape naming no instance made every series `unattributed`, known only at the end | Fixed (D-284): `server.attribution` in the meta line, a CLI warning before load |
| R-4 | Bug | Only `httpx.TransportError` was caught: a `DecodingError` mid-run aborted the soak and lost its last row and the summary, and at the baseline the CLI exited 1 with a traceback | Fixed (D-272): every `httpx.HTTPError` is a failed scrape |
| R-5 | Bug | A value that is not a number put the body's token into `server.error` and the CLI's message | Fixed (D-272): `<metric> has a value that is not a number` |
| R-6 | Risk | The stop rule ended a soak on a cold-start burst in its warm-up, which a ramp's `warm_s` would not | Fixed (D-278): warm-up windows never stop a soak |
| R-7 | Docs | `t_s` was documented as the window's end though taken after the drain; the tenant pool pair named no `instrument_*`; the CLI ignored `--window-s` without `--soak-s` and `--step-s`/`--warm-s` with it | Fixed: `t_s` described as built (D-275), `instrument_tenant_pools` named, the options refused with exit 2 (D-275). The changelog entry has no room for `LoadPlan.metrics` or `--soak-s` under 320 characters and is unchanged |
| R-8 | Test | Two engine tests needed a call inside a 50 ms real window, so a scheduler stall could empty it | Fixed: the goodput test runs 0.2 s windows and asks for goodput in one fitted window; the stop test accepts whichever window past the warm-up first saw a call |

## Review findings — 2026-11-06 (PR #872)

CodeRabbit's and CodeAnt's reviews of `f79908a42`. Every fix has a test that fails without it.

| # | Severity | Finding | Status |
|---|---|---|---|
| R-9 | Docs | The start warning for a scrape with labelled and unlabelled series said no server series would be fitted, though the labelled ones are | Fixed (D-284): "its unlabelled series may not be fitted"; tested per attribution value |
| R-10 | Bug | Client drift was fitted on the rounded `t_s`: with very short windows four answered windows could share one, `statistics.linear_regression` raised, and the run file kept no summary | Fixed (D-276): fitted on full precision window ends; points that leave no slope are `inconclusive` |
| R-11 | Bug | Windows were not continuous: while a window drained and its scrape ran, the load went on uncounted and out of the stop rule's sight, and every scrape lengthened the run | Fixed (D-285): windows back to back on a fixed schedule, the drain and the scrape beside the next window |
| R-12 | Bug | Each window restarted the open model's arrival schedule with an immediate arrival, so `rate=0.001` sent about one request per window | Fixed (D-285): one arrival schedule for the whole soak |
| R-13 | Risk | `drift: none flagged` printed when no server series had been fitted at all | Fixed (D-279): the counts per status, or "not evaluated" and why |
| R-14 | Bug | A sample's timestamp was dropped unread, so `forze_x 12 not-a-timestamp` passed | Fixed (D-273): a signed 64-bit integer, or the scrape is refused |
| R-15 | Security | Parser errors still repeated the line's metric name, so a name-shaped secret in a misrouted answer reached `server.error` | Fixed (D-272, D-273): the line's number and what is wrong, no text from it |
| R-16 | Risk | A window a stop cut short fed the client fit, where one slow answer could flag latency drift | Fixed (D-276): left out of the client fit; its scrape still counts |
| R-17 | Bug | `read_run` took any `warm`; a string `"false"` is truthy and skipped that window's `--fail-on` gate | Fixed (D-279): `warm` and `cut_short` must be booleans, or the file is refused |
| R-18 | Risk | An unknown label-value escape was read as its character, accepting malformed text and merging distinct series | Fixed (D-273): only `\\`, `\"` and `\n`; another refuses the scrape |
| R-19 | Bug | The soak waited for its last drain and scrape with the load still running and its calls unrecorded, and a drain or scrape longer than a window pushed later boundaries back | Fixed (D-285): boundaries fixed at `started + n × window_s`, each window's drain and scrape from its close, rows in window order, and no sends after the last boundary or a stop |

## Decision-row outcomes — 2026-11-06 (RFC 0084 P4)

The maintainer accepted D-271, D-272, D-274, D-275, D-276, D-277, D-278, D-279, D-283, D-284
and D-285 as proposed, now RFC 0084 §11 rows 67 to 77. Row 71, from D-276, amends row 26.
Row 69 applies row 22 per series: a series labelled with its own process is fitted even when
scrapes name several instances, and every unlabelled gauge is `interleaved`, as row 22 says; row
22 stays `LOCKED` as written, and §5.8 stands as designed. The drifts D-275 (with its row, as D-221
departed), D-281 and D-282 are accepted as departures; D-281 and D-282 get no row. D-270, D-273
and D-280 proposed no row; subscribers during a soak (D-280) are demand-gated. With P3 and P4
in, every scheduled phase of RFC 0084 has shipped, and the RFC is marked complete.

| RFC | Row | Outcome | Grade | Decision | From |
|---|---|---|---|---|---|
| 0084 | 67 | Accepted | `ASSUMED` | The soak fits `forze_*` gauges and counters and the process gauges, not histograms | D-271 |
| 0084 | 68 | Accepted | `ASSUMED` | A soak scrapes `LoadPlan.metrics` without a credential, before sign-in and after every window | D-272 |
| 0084 | 69 | Accepted, **applies row 22 per series** | `ASSUMED` | A series labelled with its process is fitted on its own; unlabelled gauges follow row 22 | D-274 |
| 0084 | 70 | Accepted | `ASSUMED` | `Soak(...)`, its `window` rows, and `--soak-s` on the CLI | D-275 |
| 0084 | 71 | Accepted, **amends row 26** | `ASSUMED` | The fit's duration, quarters, threshold, `sparse` and `inconclusive`, and client latency | D-276 |
| 0084 | 72 | Accepted | `ASSUMED` | Capacity pairs are a listed table; a gauge at capacity is `at_capacity` | D-277 |
| 0084 | 73 | Accepted | `ASSUMED` | A soak stops at the first window past its warm-up that passes the stop rule | D-278 |
| 0084 | 74 | Accepted | `ASSUMED` | `compare` matches soak windows by number and never gates on warm-up | D-279 |
| 0084 | 75 | Accepted | `ASSUMED` | A union worker's points are stamped at its snapshot write | D-283 |
| 0084 | 76 | Accepted | `ASSUMED` | The meta line records `server.attribution`; the CLI warns before load | D-284 |
| 0084 | 77 | Accepted | `ASSUMED` | Windows run back to back on a fixed schedule; nothing is sent after the last boundary | D-285 |

---

# Unit 25 · RFC 0081 P1 — the gate seam and the local preset's gate

Branch `feat/authn-eligibility-seam`, cut from `main` at `e9eac5fda`. RFC 0081 P1 per §12: W1
(§5.2) and W2 (§5.3), the §6 W1 and W2 tests, the §7 pages those two touch, and the changelog's
**Added** entry. Not built, as §12 assigns them to later phases: W4, the `allow_all` posture
finding (P2), and W3, the freeze-time requirement check with provider-level findings (P3). Rows
4, 5, 6, 10, 11 and 14 hold as written. The `LOCKED` rows 1, 2 and 3 hold, and D-286 closes them
out. Rows 7, 8, 9, 12, 13 and 15 belong to P2 and P3.

**Drift count: 0.** One entry, D-286, a close-out.

**Where each item lives.** The seam (`EligibilityChoice`, the construction refusal, the routed
registration) is in
[`authn/execution/deps/module.py`](../src/forze_identity/authn/execution/deps/module.py). The
config gate is in [`builtin/local/eligibility.py`](../src/forze_identity/builtin/local/eligibility.py).
The detecting factory is in [`builtin/local/deps.py`](../src/forze_identity/builtin/local/deps.py),
and the passthrough in [`builtin/local/wiring.py`](../src/forze_identity/builtin/local/wiring.py).
§6's W1 tests extend
[`test_authn_execution_deps.py`](../tests/unit/test_forze_authn/test_authn_execution_deps.py).
Two more W1 cases run a factory's gate end to end over the fast path's stack, in
[`test_eligibility_skip.py`](../tests/unit/test_forze_identity/authn/test_eligibility_skip.py): a
warm API key still reads, and a logout still locks the principal. The W2 tests are in
[`builtin/local/test_eligibility.py`](../tests/unit/test_forze_identity/builtin/local/test_eligibility.py).

## D-286 — Close-out: the default, `allow_all` and the skips hold

- **Touches:** rows 1, 2 and 3 (`LOCKED`).
- **Kind:** resolved.
- **Built:**
  - **Row 1.** The default stays `"policy_principal"`
    ([`module.py`](../src/forze_identity/authn/execution/deps/module.py), the `eligibility`
    field). The local preset picks its gate by what is wired and keeps today's gate wherever
    the policy-principal document resolves, so it changes no default either.
  - **Row 2.** `ConfigurableAllowAllEligibility` is registered only for the literal
    `"allow_all"`. The local preset passes `ConfigurableLocalPrincipalEligibility` unless the
    caller passes a choice, and no other path selects it.
  - **Row 3.** `_api_key_skip`, `_principals_to_lock` and
    `ConfigurablePolicyPrincipalEligibility` in
    [`deps.py`](../src/forze_identity/authn/execution/deps/deps.py) are unchanged on this
    branch. The skips still test for the default gate's class positively, and the lock still
    tests negatively for `allow_all`.
- **Evidence:** sabotages run on this branch, each reverted after.
  - Making `_api_key_skip` accept any gate but `allow_all` failed
    `test_a_gate_factory_reads_on_every_api_key_verification` and
    `TestAGateFactoryNeverSkips::test_an_api_key_never_skips_its_read`.
  - Making `_principals_to_lock` test positively for the default gate failed
    `test_a_logout_locks_the_principal_only_where_an_issue_does[own-reads2]` and
    `TestAGateFactoryNeverSkips::test_an_epoch_raise_locks_the_principal_for_every_gate_but_allow_all[factory]`.
  - Making the local factory always build the default gate failed
    `TestDetection::test_without_a_policy_principal_store_the_config_is_the_registry` and
    `TestThePreset::test_it_authenticates_its_own_keys_without_an_authz_plane`.
- **Action:** decided.

---

# Unit 26 · RFC 0081 P2 — `allow_all` is a posture finding

Branch `feat/authn-allow-all-posture`, cut from Unit 25's branch at `f303416e5`. RFC 0081 P2
per §12: W4 at module level (§5.4), the §6 W4 tests, the §7 pages it touches, and the
changelog's **Changed** entry, marked **Breaking**. Not built: P3's provider walk, which covers
wiring passed as built `Deps` (row 15). Rows 1 to 6, 10, 11, 14 and 15 hold as written. The
`LOCKED` row 9 holds, and D-287 closes it out. Rows 7, 8, 12 and 13 belong to P3.

**Drift count: 0.** Two entries, D-287 and D-288: one close-out and one `spec-gap`.

**Where each item lives.** `AuthnDepsModule.posture_findings` and the construction warning are in
[`authn/execution/deps/module.py`](../src/forze_identity/authn/execution/deps/module.py). The
tests are in
[`test_allow_all_posture.py`](../tests/unit/test_forze_identity/authn/test_allow_all_posture.py).

## D-287 — Close-out: `allow_all` refuses under a production posture

- **Touches:** row 9 (`LOCKED`).
- **Kind:** resolved.
- **Built:** `AuthnDepsModule` reports one `authn_eligibility:<route>` finding per route whose
  eligibility it registers, with `eligibility="allow_all"` and with no other value. Under a
  production posture, an unset environment included, `build_runtime` refuses the boot unless an
  `Exempt` names the target. Outside production the construction warning
  (`authn.eligibility.allow_all`) is all there is. Construction runs however the module is
  passed, so wiring passed as built `Deps` gets the warning and, until P3, no finding.
- **Evidence:** `test_allow_all_posture.py`. Under `ProductionPosture` with `env` unset and with
  `env="production"`, `build_runtime` raises `production_posture_refused` naming each route. An
  `Exempt` for every route lets it build, and one for a single route still refuses the other.
  Under `env="dev"`, and with no posture, it builds and warns once. Built `Deps` warn too.
  Renaming `posture_findings` away failed four of the file's tests; it was restored.
- **Action:** decided.

## D-288 — The one-line `Exempt` is named in the changelog, not the consumer

- **Touches:** §12 P2 ("the release notes name bi-backend's one-line `Exempt`"), §5.7.
- **RFC said:** the release notes name the consumer's `Exempt`.
- **Found:** `CHANGELOG.md` is what a release is cut from, and its readers are every
  application on forze. An entry naming one private consumer tells the rest nothing they need.
- **Built:** the **Breaking** entry gives the line every affected deployment adds:
  `Exempt(target="authn_eligibility:<route>", reason=...)`. The PR description names the known
  consumer and its reason (D6).
- **Class:** `spec-gap`. §12 did not say which release notes it meant.
- **Proposed row (RFC 0081):** `ASSUMED`. The P2 changelog entry shows the `Exempt` line, and the
  consumers it affects are named in the PR only.

---

# Unit 27 · RFC 0081 P3 — refusing an unbuildable gate at boot

Branch `feat/authn-requirement-check`, cut from Unit 26's branch at `ed8c330d8`. RFC 0081 P3 per
§12: W3 (§5.5), meaning `Requirement`, `DeclaresRequirements`, `ProviderStore.providers()` and
the freeze check. Also built: the policy-principal declaration (row 8), provider-level posture
findings with one `ConfigurableAllowAllEligibility` per route (row 9), the §6 W3 tests, the §7
pages, and the changelog's **Changed** entry, marked **Breaking**. §10 Q3 is settled as row 7
says: the check runs in `freeze()`, which had everything it needed. Rows 1 to 6, 10, 11, 14 and
15 hold as written, and row 8 holds. The `LOCKED` rows 7 and 9 hold as D-291 to D-293 refine
them, and D-294 closes them out. Rows 12 and 13 are decided by D-289 and D-290.

**Drift count: 0.** Six entries, D-289 to D-294: four `spec-gap`, one `discovery` and one
close-out.

**What the check cost forze's own suites (§9).** Four tests changed, and none of them predates
this RFC's branches. Three are this RFC's own P1 and P2 tests: they wired the default gate
without its store and now give it one, or assert the boot refusal. The fourth built
`ConfigurableAllowAllEligibility()`, which now takes its route. That class is not exported. The
unit suite and the authn integration suites pass otherwise, so no other forze test wires a gate
it could never build.

**Where each item lives.** The record and the protocol are in
[`contracts/deps/requirements.py`](../src/forze/application/contracts/deps/requirements.py), and
the walk is in [`contracts/deps/store.py`](../src/forze/application/contracts/deps/store.py)
(`providers`). The check and the provider-level findings are in
[`execution/deps/registry.py`](../src/forze/application/execution/deps/registry.py)
(`_refuse_unbound_requirements`, `_provider_findings`, `freeze`). The declarations and the
per-route `allow_all` gate are in
[`authn/execution/deps/deps.py`](../src/forze_identity/authn/execution/deps/deps.py). The tests
are in
[`test_deps_requirements.py`](../tests/unit/test_forze/application/execution/test_deps_requirements.py)
and
[`test_eligibility_requirement.py`](../tests/unit/test_forze_identity/authn/test_eligibility_requirement.py).
The changelog also gains an **Added** entry beside §7's **Changed** one, so the new public names
are recorded.

## D-289 — `Requirement` and `DeclaresRequirements` live beside the store, and the remedy is a string

- **Touches:** row 12 (`OPEN`), §5.5.
- **RFC said:** settle the names and module of the record and the protocol, and the remedy's
  shape: a string on the record, or a hint keyed by error code.
- **Built:** both keep the sketch's names. They live in
  [`contracts/deps/requirements.py`](../src/forze/application/contracts/deps/requirements.py)
  and are exported from `forze.application.contracts.deps` beside `ProviderStore`. The remedy is a
  string on the record.
- **Because:** the refusal is the only place a remedy is read. A hint keyed by error code would
  put every provider's remedy into one shared table, under a code that names none of them.
- **Class:** `spec-gap`. Row 12 left it to execution.
- **Proposed row (RFC 0081):** `ASSUMED`. `Requirement(key, route, remedy: str)` and
  `DeclaresRequirements` live in `forze.application.contracts.deps.requirements` and are
  exported from `forze.application.contracts.deps`.

## D-290 — Principal deactivation declares its authz registry route

- **Touches:** row 13 (`OPEN`), §8 ("Other cross-plane requirements").
- **RFC said:** decide by the size of P3's diff whether `ConfigurablePrincipalDeactivation`
  declares its authz registry route in the same change.
- **Built:** it declares `(PrincipalRegistryDepKey, authz_route)`. The remedy names the two ways
  out: wire the authz plane's principal registry on that route, or drop the route from
  `principal_deactivation`. It is the same mechanism, and its diff is a method and a test.
- **Class:** `spec-gap`. Row 13 left it to execution.
- **Proposed row (RFC 0081):** `ASSUMED`. `ConfigurablePrincipalDeactivation` declares
  `(PrincipalRegistryDepKey, authz_route)`, so deactivation without the authz registry is refused
  at freeze, in the same **Breaking** entry.

## D-291 — A class registered as a factory declares nothing

- **Touches:** row 7 (`LOCKED`) and row 9 (`LOCKED`), §5.5's sketch
  (`isinstance(provider, DeclaresRequirements)`).
- **Found:** a class registered as a factory passes the protocol check, because `isinstance`
  against a `runtime_checkable` protocol finds the method in the class's own namespace. Calling
  that method on the class fails for want of `self`, so a factory registered as `SomeClass`
  rather than `SomeClass()` would crash the freeze. A mock does not pass: on Python 3.12 and later
  the check reads attributes statically, so a `Mock`'s dynamic ones are not seen. This entry was
  first drafted on the opposite premise, that mocks pass. `test_a_mock_declares_nothing` refuted
  it before the draft reached this log.
- **Built:** `freeze()` reads a provider's requirements, and its posture findings, only when the
  provider is an instance and the protocol check passes. Row 7 is otherwise as written.
- **Class:** `discovery`.
- **Proposed row (RFC 0081):** `ASSUMED`. Only an instance declares requirements or posture
  findings. A class registered as a factory declares nothing.

## D-292 — A refusal lists every unbound requirement

- **Touches:** row 7 (`LOCKED`), §5.5's sketch (raise at the first unbound frame).
- **Built:** `freeze()` collects every unbound requirement and raises once
  (`dependency_requirement_unbound`). There is one sentence per frame, sorted, and each remedy
  is given once. Wiring that misses one store on several routes then learns it in one boot.
- **Class:** `spec-gap`. The sketch shows the check, not how several failures report.
- **Proposed row (RFC 0081):** `ASSUMED`. One refusal names every unbound requirement, sorted, and
  each distinct remedy once.

## D-293 — Findings are deduplicated where they are collected

- **Touches:** row 9 (`LOCKED`), §5.4 ("the duplicate is dropped by `(target, rule)`
  (`posture.py:300`)").
- **Found:** `ProductionPosture.findings` deduplicates. `FrozenDepsRegistry.posture_findings`
  and the `WiringReport` built from it would still carry a module-passed `allow_all` route twice,
  once from the module and once from its provider.
- **Built:** `freeze()` keeps the first finding per `(target, rule)`, modules first, then
  providers in registration order.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0081):** `ASSUMED`. `DepsRegistry.freeze()` collects posture findings from
  modules and then from registered providers, keeping one per `(target, rule)`.
## D-294 — Close-out: the boot refusal and the provider-level finding hold

- **Touches:** rows 7 and 9 (`LOCKED`).
- **Kind:** resolved.
- **Built:**
  - **Row 7.** `DepsRegistry.freeze()` walks `ProviderStore.providers()` and refuses
    (`configuration`, `dependency_requirement_unbound`) a declared frame that has neither its
    route nor a plain fallback registered. The walk is per provider, so built `Deps` are checked.
    The refusal names keys and routes only.
  - **Row 9.** Under `eligibility="allow_all"`, each route registers its own
    `ConfigurableAllowAllEligibility(route=...)`, which reports `authn_eligibility:<route>`.
    `freeze()` collects it from built `Deps` as well as from the module.
- **Evidence:** sabotages run on this branch, each reverted after.
  - Removing the check from `freeze()` failed six tests across both files, the built-`Deps` and
    OIDC preset cases included.
  - Dropping the provider findings failed
    `TestAllowAllPassedAsBuiltDeps::test_a_production_posture_refuses_it` and
    `test_a_providers_findings_are_collected_from_built_deps`.
  - Keeping duplicates failed the two report-once tests.
  - `test_a_provider_needing_an_unregistered_route_refuses_the_freeze` pins the refusal's full
    text, which carries no value.
- **Action:** decided.

# Unit 28 · RFC 0081 P3 review — deactivation also declares its token lifecycle

Branch `feat/deps-requirement-check` (#945): Unit 27's work rebased onto `main` after #944, plus
the fixes from #945's review. One of them extends D-290; the others change docs only.

**Drift count: 0.** One entry, D-295, a `spec-gap`.

## D-295 — Principal deactivation also declares its route's token lifecycle

- **Touches:** row 13 (`OPEN`), as D-290 decided it.
- **Found:** in review on #945. `ConfigurablePrincipalDeactivation` resolves `TokenLifecycleDepKey`
  on its own authn route as well as the authz registry, and `AuthnDepsModule` does not require a
  `principal_deactivation` route to be a `token_lifecycle` one. D-290 declared only the registry,
  so that wiring still booted and failed on the first deactivation.
- **Evidence:** `src/forze_identity/authn/execution/deps/deps.py:772` resolves the token
  lifecycle; `tests/unit/test_forze_identity/authn/test_eligibility_requirement.py:111` failed
  before the declaration (`DID NOT RAISE`).
- **Built:** the factory takes the `route` it is registered for and declares
  `(TokenLifecycleDepKey, route)` next to `(PrincipalRegistryDepKey, authz_route)`
  (`deps.py:757`). The remedy names the two ways out: add the route to `token_lifecycle`, or drop
  it from `principal_deactivation`.
- **Class:** `spec-gap`. What deactivation resolves was readable in its code before P3, and D-290
  looked only at the registry.
- **Proposed row (RFC 0081):** `ASSUMED`. `ConfigurablePrincipalDeactivation` declares
  `(PrincipalRegistryDepKey, authz_route)` and `(TokenLifecycleDepKey, <its route>)`. This
  replaces D-290's proposed row.
- **Action:** decided.

# Unit 29 · RFC 0082 P1 — tenant-held role bindings

Branch `feat/authz-tenant-role-bindings`, cut from `main` after #945. RFC 0082 P1 per §12:
§5.1–§5.8, the §6 tests and the §7 pages. Rows 1, 2, 4, 6 and 7 (`LOCKED`) hold as written, and
D-302 closes them out. Rows 3, 8, 9, 11 to 14, 17 and 19 hold as written. Rows 15, 16 and 18 are
decided by D-296 to D-298. Rows 5 and 10 are departed from by D-299 and D-298. The plan listed
every one of these before any code was written, and the maintainer accepted it.

The recipe's table and index pass startup schema validation with no warnings, run from the page
itself (`tests/integration/test_forze_authn/test_pg_identity_docs_ddl.py`). A separate test proves
the index refuses a second row per tenant and per none, and lets one of each stand side by side.

**Drift count: 0.** Seven entries, D-296 to D-302: six `spec-gap` (D-296 to D-298 settle the `OPEN`
rows, D-298 and D-299 depart from `ASSUMED` rows 10 and 5) and one close-out.

## D-296 — The tenant is matched over the principal's rows, on every backend

- **Touches:** row 15 (`OPEN`), §5.2, §5.3.
- **RFC said:** settle whether the predicate runs in the binding query or as a Python filter by
  whether every document adapter passes the conformance test with the query form.
- **Built:** a Python filter, on every backend. `_direct_role_ids` reads the principal's rows as
  it did and keeps a row when `scope_tenant_id` is `None` or the bound tenant
  (`src/forze_identity/authz/services/grants.py:385`). The adapter's exact-tenant lookup does the
  same over the role's rows.
- **Why:** Firestore refuses the null check the query form needs (§3), so by the row's own test
  the query form does not pass everywhere. One path beats a per-backend switch, and both reads
  already fetched every row of the principal, so it adds no reads.
- **Evidence:** `test_tenant_held_role_bindings` passes on the Firestore emulator, Mongo and
  Postgres, and over mock storage
  (`tests/unit/test_forze_authz/test_tenant_role_bindings.py:129`).
- **Class:** `spec-gap`. Row 15 left it to execution.
- **Proposed row (RFC 0082):** `ASSUMED`. The bound tenant selects principal-role bindings as a
  filter over the principal's rows, on every backend.
- **Action:** decided.

## D-297 — The adapter reads the invocation tenant through its resolver

- **Touches:** row 16 (`OPEN`), §5.3.
- **RFC said:** pick how `RoleAssignmentAdapter` reads the invocation tenant by what the deps
  factory already passes.
- **Built:** through the resolver. The factory already gives the resolver the request context
  (`src/forze_identity/authz/execution/deps/deps.py:47-66`), so the resolver's private tenant
  read and scope check became public: `invocation_tenant()` and
  `require_scope_matches_invocation()` (`grants.py:162`, `:180`). The adapter adds no field.
- **Class:** `spec-gap`. Row 16 left it to execution.
- **Proposed row (RFC 0082):** `ASSUMED`. `RoleAssignmentAdapter` reads the invocation tenant
  through `AuthzGrantResolver.invocation_tenant()`.
- **Action:** decided.

## D-298 — Tenant management names its authz route or declares it keeps roles

- **Touches:** row 18 (`OPEN`), row 10 (`ASSUMED`), §5.4.
- **RFC said:** a runtime with tenant management and a role-assignment port but no `authz_route`
  is refused at startup, detected at module build or when the management port is first resolved,
  whichever is earliest and sees both modules.
- **Found:** neither point sees both modules. A module sees only itself at construction, the
  first resolve is at request time rather than startup, and the freeze check RFC 0081 added can
  say "Y is missing" but not "X is registered without Y".
- **Built:** `TenancyDepsModule` with `tenant_management` must name `authz_route=...` or pass
  `detach_keeps_roles=True`. Naming neither is refused at construction
  (`tenancy_detach_roles_unset`), and so is naming both (`tenancy_detach_roles_ambiguous`)
  (`src/forze_identity/tenancy/execution/deps/module.py:83`, `:98`). With `authz_route` set, the
  management factory declares `Requirement(RoleAssignmentDepKey, authz_route)`, so a route that
  names authz but is not wired is refused at freeze
  (`src/forze_identity/tenancy/execution/deps/deps.py:70`).
- **Departure from row 10:** the trigger is wider than "tenant management and a role-assignment
  port". A deployment with tenant management and no authz plane must now declare
  `detach_keeps_roles=True`. Of the surveyed consumers only bi sets `tenant_management`, and it
  is the consumer this RFC is for. The maintainer accepted this in the plan.
- **Evidence:** `tests/unit/test_forze_tenancy/test_tenancy_deps_module.py:72`, `:102`.
- **Class:** `spec-gap`. The row assumed a detection point that does not exist.
- **Proposed row (RFC 0082):** `ASSUMED`. `TenancyDepsModule(tenant_management=...)` names
  `authz_route` or declares `detach_keeps_roles=True`, refused at construction otherwise; with
  `authz_route`, freezing requires the role assignment on that route.
- **Action:** departed.

## D-299 — Revoking a tenant's roles is not checked against the bound tenant

- **Touches:** row 5 (`ASSUMED`), §5.3 ("Like the other writes, it refuses a `tenant_id` that
  contradicts a bound tenant").
- **Found:** detach runs from wherever the caller is bound. `LeaveTenant` lets a member leave any
  tenant it belongs to (`src/forze_kits/aggregates/tenancy/handlers.py:131`), and
  `RemoveMember` takes the tenant from its arguments
  (`src/forze_kits/aggregates/tenancy_admin/handlers.py:81`). With the check, leaving T from a
  request bound to U would fail the detach.
- **Built:** `revoke_tenant_roles` skips the mismatch check
  (`src/forze_identity/authz/adapters/role_assignment.py:146`). It only removes grants, so it
  cannot widen one. A tenant-aware binding store is the exception: it reads only the bound
  tenant's rows, so there a different tenant is refused (`:152`) rather than left in force. The
  check keys on the store, not the spec's mode, because tenant management builds the port from a
  bare `AuthzSpec(name=authz_route)`, whose mode is `global`. The first draft keyed it on the
  mode, and self-review before the PR found it would silently keep the roles there. The other
  writes keep the check, and run it before `effective_tenant` so a contradiction is refused as
  `authz.scope_tenant_mismatch`, as row 5 says, not `tenant_mismatch`
  (`role_assignment.py:198`).
- **Evidence:** `tests/unit/test_forze_authz/test_tenant_role_bindings.py:336`, `:357`.
- **Class:** `spec-gap`. Both callers were readable before code.
- **Proposed row (RFC 0082):** `ASSUMED`. `assign_role` and `revoke_role` take their tenant as
  row 5 says; `revoke_tenant_roles` takes it from its argument, refused only over a tenant-aware
  binding store, which reaches the bound tenant's rows alone.
- **Action:** departed.

## D-300 — Detach drains every membership row

- **Touches:** none; found in `detach_principal` while rewriting it for §5.4.
- **Found:** it killed the first page of a principal's memberships in a tenant
  (`find_many` without paging), so rows past it survived.
- **Built:** it reads them through `_all_bindings`, the cursor drain the listings use
  (`src/forze_identity/tenancy/adapters/management.py:138`). Fixed in passing with the
  maintainer's agreement on the plan, and recorded under **Fixed** in the changelog.
- **Evidence:** `tests/unit/test_forze_tenancy/test_tenant_management_adapter.py:218`.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0082):** `ASSUMED`. `detach_principal` removes every membership row of
  the pair.
- **Action:** decided.

## D-301 — `authz.role_held_globally` is documented on the port, not in the errors page

- **Touches:** §7 (`reference/errors.md`: `authz.role_held_globally`).
- **Found:** `pages/docs/reference/errors.md` documents error kinds and how they render
  (`:11`, `:27`), and lists no individual code. One code there would be the page's only one.
- **Built:** the code, its kind and status are on the `RoleAssignmentPort` row of
  `pages/docs/reference/contracts/identity.md:143`, and in the assign and revoke table on the
  identity page.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0082):** `ASSUMED`. `authz.role_held_globally` is documented where the
  port is, not in the errors page.
- **Action:** decided.

## D-302 — Close-out: isolation, the representation and the write rules hold

- **Touches:** rows 1, 2, 4, 6 and 7 (`LOCKED`).
- **Kind:** resolved.
- **Built:**
  - **Rows 1 and 2.** Only the binding carries a tenant: a nullable `scope_tenant_id` on
    `PrincipalRoleBinding`, its create command and read model; catalogue rows are unchanged
    (`src/forze_identity/authz/domain/models/bindings.py:41-70`).
  - **Row 4.** Decisions, grant queries and `list_roles` select by the bound tenant only, and
    with nothing bound only global rows hold, whatever scope is passed (`grants.py:385`).
  - **Row 6.** An unscoped assign inside a tenant writes that tenant (`role_assignment.py:95`).
  - **Row 7.** A revoke inside a tenant of a role held globally is refused with
    `authz.role_held_globally`; with no tenant it removes every row of the role
    (`role_assignment.py:126`).
- **Evidence:**
  - `test_tenant_role_bindings.py:129`, `:141`, `:233`, `:275`, which sabotages fail: the
    resolver ignoring the tenant (4 failed), assign writing a global row (7), the revoke
    ignoring a global row (4), the lookup ignoring the tenant (2), and `revoke_tenant_roles`
    killing every row (2).
  - The DST check `no_permission_outside_its_tenant` (`src/forze_dst/oracle/invariants.py:848`):
    `tests/unit/test_forze_authz/test_tenant_role_bindings_dst.py:200` holds under the grants
    cache. Seeding the role in every tenant makes it fire (`:203`), and the resolver ignoring
    the tenant fails it.
- **Action:** decided.

# Unit 30 · RFC 0082 P1 review — stores that follow the bound tenant

Branch `feat/authz-tenant-role-bindings` (#947): fixes from the PR's review. Two of them revise
Unit 29's decisions, in D-303 and D-304. The rest change no decision:

- A revoke now forgets the principal in a `finally`, so a kill that fails partway does not leave
  the cache serving a deleted grant.
- The DST invariant reads an event with no `outcome` as a success, because `record_operation`
  records only returned operations and stamps none.
- The recipe's migration drops Postgres's default-named `(principal_id, role_id)` constraint, and
  a test runs that migration from the page against a pair-constrained table.

One finding is refuted without a change. A concurrent `assign_role` landing between detach's
revoke and its membership removal leaves a role pre-staged for a non-member. Row 11 allows that,
§9 accepts it, and assigning right after the detach commits reaches the same state.

**Drift count: 0.** Two entries, D-303 and D-304, both `spec-gap`.

## D-303 — In a partitioned store, a row without a tenant is the bound tenant's

- **Touches:** row 9 (`ASSUMED`), §5.6 ("In that configuration the column is redundant but
  harmless"), and D-302's row 7 close-out.
- **Found:** in review on #947. A store that confines rows to the bound tenant (tenant-aware, as
  `require_invocation_tenant` demands) still holds rows written before `scope_tenant_id`
  existed, and they read as `None`. Inside T, `revoke_role` took such a row for a global one and
  refused with `authz.role_held_globally`. The suggested revoke with no tenant bound is refused
  by that storage too, so an existing grant could not be revoked at all. `revoke_tenant_roles`
  also skipped those rows, so leaving T kept them.
- **Built:** a store is partitioned when its binding port is tenant-aware or the spec is
  `require_invocation_tenant` (`src/forze_identity/authz/adapters/role_assignment.py:269`). There,
  every row read is the bound tenant's: `None` and T both match T (`:281`), and the refusal applies
  only to a shared store (`:124`). Resolution needed no change, because a row storage confines to
  T was already held only in T.
- **Evidence:** `tests/unit/test_forze_authz/test_tenant_role_bindings.py:427` (revoke, assign
  and detach over such rows). Treating every store as shared fails four tests.
- **Class:** `spec-gap`. §5.6 considered new rows only.
- **Proposed row (RFC 0082):** `ASSUMED`. Over a binding store that confines rows to the bound
  tenant, a row naming no tenant is that tenant's binding, for assign, revoke and
  `revoke_tenant_roles`.
- **Action:** decided.

## D-304 — Revoking a tenant's roles runs with that tenant bound

- **Touches:** row 5 (`ASSUMED`) as D-299 departed from it, and row 10 (`ASSUMED`).
- **Found:** in review on #947. A store can follow the bound tenant without being tenant-aware:
  a relation resolved per tenant (the `namespace` tier) is a configuration fact the port does not
  expose. D-299 refused another tenant only over a tenant-aware store. Leaving T from inside U
  over such a relation read U's rows, kept T's, and then removed the membership, so attaching
  again restored the roles.
- **Built:** `revoke_tenant_roles` binds T, keeping the caller's identity, for its reads and
  kills (`role_assignment.py:158`, `:290`). Any store that follows the bound tenant, by column or
  by relation, then reaches T's rows. This replaces D-299's refusal. A resolver without a context
  cannot rebind, and there a partitioned store bound to another tenant is still refused.
- **Not covered:** a per-tenant relation that is not tenant-aware, in `global` mode, holding rows
  written before the column. The adapter cannot tell it from a shared store, so those rows read
  as global: a revoke in T refuses them, and leaving T keeps them. `require_invocation_tenant`
  refuses ports that are not tenant-aware, so this is a per-tenant catalog wired as `global`.
  Migrating those rows to their tenant closes it.
- **Evidence:** `tests/unit/test_forze_authz/test_tenant_role_bindings.py:469`. It fails without
  the rebinding.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0082):** `ASSUMED`. `revoke_tenant_roles(subject, tenant_id=T)` runs with
  T bound, from wherever the caller is bound. This replaces D-299's proposed row for that call.
- **Action:** decided.

## D-305 — Leaving from another tenant forgets the principal at once

- **Touches:** D-304, row 13 (`ASSUMED`; the grants cache and the RFC 0068 broadcast do not
  change), §5.5.
- **Found:** in review on #947. With a client per tenant (the `dedicated` tier), D-304's
  rebinding sends T's kills to T's own client, outside the caller's transaction, while `forget`
  waits for that transaction to commit. If the caller's transaction rolls back, the kills stay
  committed and the forget never runs, so the cache keeps serving the removed roles until its TTL.
- **Built:** when `revoke_tenant_roles` rebinds to another tenant, it also forgets the
  principal at once, here and through the broadcast, with the new
  `AuthzGrantResolver.forget_now` (`src/forze_identity/authz/services/grants.py:316`,
  `src/forze_identity/authz/adapters/role_assignment.py:180`). The deferred forget still runs at
  commit, for kills that do commit with the caller's transaction, so there the early forget
  costs one miss. Without a rebinding nothing changes. If the caller's transaction rolls back,
  the membership stays and the roles are gone: §5.4's order, a member without roles.
- **Evidence:** `tests/unit/test_forze_authz/test_tenant_role_bindings.py:485`. Leaving from U
  forgets before the commit, and leaving from T waits for it. Dropping the early forget fails
  the first test.
- **Class:** `spec-gap`. Row 13 holds for every write that commits with the caller's
  transaction; this one may not.
- **Proposed row (RFC 0082):** `ASSUMED`. `revoke_tenant_roles` from another tenant forgets
  the principal at once as well as at commit.
- **Action:** decided.

**Drift count: 0.** Unit 30 now holds three entries, D-303 to D-305, all `spec-gap`.

## D-306 — The binding ports agree on tenant awareness or are refused

- **Touches:** D-303, which reads partitioning off the query port.
- **Found:** in review on #947. Query and command routes are registered apart. A tenant-aware
  binding query over a command port that is not would write a binding outside the partition the
  reads select from, so a role assigned in T would not grant there.
- **Built:** `RoleAssignmentAdapter` refuses at construction a principal-role binding query and
  command port that disagree on tenant awareness (`configuration`,
  `authz_binding_ports_tenancy_mismatch`)
  (`src/forze_identity/authz/adapters/role_assignment.py:81`).
- **Evidence:** `tests/unit/test_forze_authz/test_tenant_role_bindings.py:429`.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0082):** `ASSUMED`. The principal-role binding query and command ports
  are both tenant-aware or neither, refused at construction otherwise.
- **Action:** decided.

**Drift count: 0.** Unit 30 now holds four entries, D-303 to D-306, all `spec-gap`.

# Unit 31 · RFC 0080 P1 — `forze schema` for the durable tables

Branch `feat/postgres-owned-schema`, cut from `main` after #948. RFC 0080 P1 per §12: the §5.1
declarations of `durable_run`, `durable_step` and `durable_schedule`, `forze schema sql` (§5.2)
and `forze schema diff` with `--check` (§5.3), the introspector's index listing, the durable
tests created from the render, the page test, the how-to and the CONTRIBUTING rule. Rows 1, 2,
3 and 16 (`LOCKED`) hold as written, and D-318 closes them out. Rows 5 to 9 and 15 hold as
written. Rows 10 and 12 are decided by D-307 and D-308. Rows 4 and 17 are departed from by
D-315 and D-316. The plan listed rows 10 and 12 and the unlisted decisions D-309 to D-314 before
any code was written, and the maintainer accepted it.

**Drift count: 0.** Twelve entries, D-307 to D-318: ten `spec-gap` (D-307 and D-308 settle the
`OPEN` rows, D-309 to D-314 fill unlisted gaps, D-315 departs from `ASSUMED` row 4, and D-317
fills cases the §5.3 table leaves out), one `discovery` (D-316, departing from row 17) and one
close-out.

## D-307 — Predicates and keys are matched as normalized text

- **Touches:** row 10 (`OPEN`), §5.3, §9 ("A shape match that misses").
- **RFC said:** match a declared predicate or expression against the catalog through a rendered
  scratch index or through normalized text, settled by the integration test over every declared
  predicate.
- **Built:** normalized text (`src/forze_postgres/kernel/catalog/owned/matching.py:206`). Casts
  are dropped, string literals kept, whitespace removed, keywords and bare names compared
  case-insensitively, and `AND`/`OR` parsed into a tree, so wrapping parentheses and nesting do
  not matter but grouping does. Keys compare as an expression plus the `indoption` direction and
  nulls order (`:219`, `:246`).
- **Why:** a scratch index needs `CREATE`, which both the read-only role (row 7) and the `READ
  ONLY` transaction refuse. A miss in either direction is safe: a declared index read as absent
  is printed again, and a retired one read as different is refused.
- **Evidence:** `tests/integration/test_forze_postgres/test_pg_owned_schema_diff.py:126` matches
  every declared predicate against what Postgres 18 deparses, and `:116` reads a fresh render
  back in sync. `tests/unit/test_forze_postgres/test_owned_schema.py:281` keeps spellings that
  differ in meaning apart.
- **Class:** `spec-gap`. Row 10 left it to execution.
- **Proposed row (RFC 0080):** `ASSUMED`. Declared predicates and keys are matched against the
  catalog as normalized text, with `AND`/`OR` compared as a tree.
- **Action:** decided.

## D-308 — The diff exits 0, 10 or 11, and keeps RFC 0077's codes for everything else

- **Touches:** row 12 (`OPEN`), §5.3 ("Exit codes").
- **RFC said:** pick the numbers for in-sync, delta and refusal, aligned with RFC 0077's
  contract.
- **Built:** `0` in sync, `10` statements printed, `11` a refusal or a warning, which wins over
  `10`. RFC 0077's `1`, `2` and `78` keep their meanings, and an unreachable database is `75`,
  since the diff only reads (`src/forze_cli/schema.py:1-19`, `:197`). `78` also covers an unset
  `FORZE_SCHEMA_DSN`, a DSN that does not parse (reported without its text, which may hold the
  password), a role without access, and a missing `postgres` extra
  (`src/forze_cli/_compat.py`). A connection is tried once before the pool opens, so a refused
  one fails at once with `75` rather than as a pool timeout (`src/forze_cli/schema.py:172`). A
  note, such as a retired column still present, changes no code.
- **Why:** `10` and `11` sit outside every code RFC 0077 assigns, so a CI job tells a migration
  gap from a crash. A warning counts with refusals because it marks state the diff could not
  decide on.
- **Evidence:** `tests/unit/test_forze_cli/test_schema_command.py:119`, `:129`, `:137`, `:157`;
  `tests/integration/test_forze_postgres/test_pg_owned_schema_diff.py:423` end to end.
- **Class:** `spec-gap`. Row 12 left it to execution.
- **Proposed row (RFC 0080):** `ASSUMED`. `forze schema diff` exits `0` in sync, `10` on a
  delta and `11` on a refusal or warning; `1`, `2`, `75` and `78` keep RFC 0077's meanings.
- **Action:** decided.

## D-309 — The declarations are public API, and `owned_relations` reports what it skips

- **Touches:** §5.1 (`owned_relations(deps) -> tuple[BoundOwnedRelation, ...]`); unlisted.
- **Found:** the RFC names the types and the walker but not where they are exported, and its
  sketched signature leaves the skipped tenant-scoped relations nowhere for the CLI to report.
- **Built:** `OwnedColumn`, `OwnedIndex`, `Retired`, `OwnedRelationShape`, `BoundOwnedRelation`,
  `OwnedRelations` and `owned_relations` are exported from `forze_postgres`
  (`src/forze_postgres/__init__.py`). `owned_relations` returns `OwnedRelations(bound,
  skipped)` (`src/forze_postgres/execution/deps/owned.py:26`, `:39`), and both commands print
  each skipped route as a warning on stderr.
- **Evidence:** `tests/unit/test_forze_postgres/test_owned_schema.py:245`;
  `tests/unit/test_forze_cli/test_schema_command.py:83`.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** `ASSUMED`. The declaration types and `owned_relations` are
  exported from `forze_postgres`; `owned_relations` returns the bound relations and the
  skipped routes.
- **Action:** decided.

## D-310 — Identifiers are quoted by forze's own `quote_ident`, checked against the server's

- **Touches:** row 16 (`LOCKED`), §5.3 ("`psycopg.sql.Identifier`, or the server's
  `quote_ident()`"); unlisted.
- **Found:** `forze schema sql` reads no database, so the server's `quote_ident()` is not there
  to call, and `psycopg.sql.Identifier` quotes every name, which breaks the bare names §5.3
  prints.
- **Built:** `quote_ident` follows Postgres's rule: bare for lower-case letters, digits and
  underscores that are not a reserved word, double-quoted with inner quotes doubled otherwise.
  The reserved words are Postgres 18's `pg_get_keywords()` rows whose `catcode` is not `U`, a
  superset of 16's and equal to 17's
  (`src/forze_postgres/kernel/catalog/owned/quoting.py:19`, `:46`). Comments replace every
  control character and line separator, not only CR and LF (`:73`). Row 16 holds.
- **Evidence:** `tests/integration/test_forze_postgres/test_pg_owned_schema_diff.py:397`
  compares it with the server over every keyword, and `:409` round-trips hostile schema and
  table names through a real server. `tests/unit/test_forze_postgres/test_owned_schema.py:335`
  parses a diff over hostile catalog names as exactly the statements meant. Returning names
  bare fails eight tests.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** `ASSUMED`. Forze quotes identifiers with its own copy of
  `quote_ident`'s rule and keyword list, tested against the server's.
- **Action:** decided.

## D-311 — A tenant-aware table adds the `tenant_id` variants and keeps the plain indexes

- **Touches:** §5.1 ("a tenant-tagged table leads its scan indexes with `tenant_id`"); unlisted.
- **Found:** "leads its scan indexes" reads as replacing them, but the unbound recovery scan
  reads the plain ones on a tagged table, and §5.3's bi example prints both.
- **Built:** a tenant-aware config on a static relation adds the `tenant_id`-leading variants
  of the recovery scan, the listing and the due scan; the plain ones stay. Retired shapes are
  declared whatever the config (`src/forze_postgres/adapters/durable/schema.py:119`, `:167`).
- **Evidence:** `tests/unit/test_forze_postgres/test_owned_schema.py:230`, `:242`.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** `ASSUMED`. A tenant-aware table's shape adds the
  `tenant_id`-leading scan indexes beside the plain ones.
- **Action:** decided.

## D-312 — `UNIQUE (idempotency_key)` is a declared unique index

- **Touches:** §5.1 (`OwnedRelationShape` has a primary key and indexes, no table constraints);
  unlisted.
- **Found:** the run table's DDL carried `UNIQUE (idempotency_key)` as a table constraint,
  which the shape has no field for.
- **Built:** a required unique index on `(idempotency_key)`, rendered as its own
  `CREATE UNIQUE INDEX` (`src/forze_postgres/adapters/durable/schema.py`). A table created with
  the constraint has a matching index, so only the fresh-install SQL on the page changes.
  `ON CONFLICT (idempotency_key)` infers either.
- **Evidence:** `tests/unit/test_forze_postgres/test_owned_schema.py:485`; the 0.24.1 snapshot,
  created with the constraint, reads in sync
  (`tests/integration/test_forze_postgres/test_pg_owned_schema_diff.py:155`).
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** `ASSUMED`. A unique table constraint is declared as a required
  unique index, which an existing constraint's index matches by shape.
- **Action:** decided.

## D-313 — The first snapshots are transcribed from the page at 0.17.0 and 0.24.1

- **Touches:** §6 ("Each release snapshots the rendered `sql` output"); unlisted.
- **Found:** no release before this one has a declaration to render.
- **Built:** `tests/support/schema_snapshots/0.17.0.sql` and `0.24.1.sql` hold the schema
  statements of `pages/docs/reference/durable-schema.md` at those tags, migrations left out. The
  release process in `CONTRIBUTING.md` gains the command that adds each later snapshot from the
  render.
- **Evidence:** `tests/integration/test_forze_postgres/test_pg_owned_schema_diff.py:155`, `:171`.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** `ASSUMED`. Snapshots before this release are transcribed from the
  reference page at each tag; each release then adds its own from `forze schema sql`.
- **Action:** decided.

## D-314 — Column types compare by family, through a map of DDL names

- **Touches:** §5.3 ("Column type family differs"), §3 (`validate_schema_types.py:125`);
  unlisted.
- **Found:** the existing family helper maps Pydantic annotations to Postgres types, not one
  DDL type name to another.
- **Built:** both sides go through `normalize_pg_type` without modifiers, then a family map:
  `text`, `varchar`, `char` and `citext` are one, and so are the integer widths
  (`src/forze_postgres/kernel/catalog/owned/matching.py:319`, `:333`).
- **Why:** §4 leaves `citext` to the application, and a wider integer serves the adapter the
  same.
- **Evidence:** `tests/unit/test_forze_postgres/test_owned_schema.py:417`, `:433`.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** `ASSUMED`. Column types compare by family: the text types are
  one, the integer widths are one, every other type is its own.
- **Action:** decided.

## D-315 — A match also requires a b-tree with default operator classes

- **Touches:** row 4 (`ASSUMED`), §5.3 ("A retired match needs all four conditions").
- **Found:** the catalog tells apart more than the four conditions name. An index with the
  retired keys may have `INCLUDE` columns or a non-default operator class, and a declared
  unique index may be `NULLS NOT DISTINCT`, which would refuse a second run without a key.
- **Built:** shapes match only on b-tree indexes. A retired match also has no `INCLUDE` columns
  and default operator classes, or it is refused like the other four failures
  (`src/forze_postgres/kernel/catalog/owned/matching.py:292`). A declared index matches with
  default operator classes and nulls distinct, and `INCLUDE` columns do not count against it
  (`:274`).
- **Evidence:** `tests/unit/test_forze_postgres/test_owned_schema.py:571`, `:676`;
  `tests/integration/test_forze_postgres/test_pg_owned_schema_diff.py:210`.
- **Class:** `spec-gap`. The catalog columns were readable before code.
- **Proposed row (RFC 0080):** `ASSUMED`. Row 4, plus: a retired match is a b-tree with no
  `INCLUDE` columns and default operator classes, and a declared index matches only a b-tree
  with default operator classes and nulls distinct.
- **Action:** departed.

## D-316 — A build the role cannot see counts as one on the table

- **Touches:** row 17 (`ASSUMED`), §9 ("A concurrent index build read as a failed one").
- **Found:** `pg_stat_progress_create_index` shows another role's build with a `NULL` table
  unless the reader has the privileges of `pg_read_all_stats`. Under the read-only role row 7
  requires, the check would never see the migration role's build.
- **Built:** a build in the database whose table reads as `NULL` counts as possibly on the
  table, so the diff warns and prints nothing for an invalid index while any such build runs
  (`src/forze_postgres/kernel/catalog/introspect/introspector.py:802`). The how-to offers
  `pg_read_all_stats` and says what it also exposes. An invalid index beside a valid match is
  dropped without a create.
- **Evidence:** `tests/integration/test_forze_postgres/test_pg_owned_schema_diff.py:263` holds a
  build in its wait for writers and runs the diff as a superuser and as the read-only role: both
  warn. `tests/unit/test_forze_postgres/test_owned_schema.py:511`.
- **Class:** `discovery`.
- **Proposed row (RFC 0080):** `ASSUMED`. Row 17, plus: a build whose table the role cannot see
  counts as one on every table, and an invalid index beside a valid match is only dropped.
- **Action:** departed.

## D-317 — The cases the §5.3 table leaves out

- **Touches:** §5.3; unlisted.
- **Found:** the table does not say how a primary key compares, what a view or a partitioned
  table under the name gets, whether a new table's indexes are built `CONCURRENTLY`, or how many
  snapshots one diff reads.
- **Built:**
  - The primary key compares as a set of columns, since `ON CONFLICT` infers either order.
  - A view, a partitioned table or any other relation but a plain table gets a refusal, and
    nothing else is compared. A partitioned table takes no `CREATE INDEX CONCURRENTLY`, so a
    printed statement would fail.
  - A missing table's indexes are created without `CONCURRENTLY`, as `sql` prints them, since
    nothing reads the table yet.
  - Every relation is read in one `READ ONLY`, `REPEATABLE READ` transaction
    (`src/forze_cli/schema.py`).

  (`src/forze_postgres/kernel/catalog/owned/diff.py:280`.)
- **Evidence:** `tests/unit/test_forze_postgres/test_owned_schema.py:367`, `:375`, `:604`.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** `ASSUMED`. The primary key compares as a set, anything but a
  plain table is refused, a new table's indexes are built plainly, and one diff reads one
  snapshot.
- **Action:** decided.

## D-318 — Close-out: no DDL runs, the declaration is the copy, the delta is live, names are quoted

- **Touches:** rows 1, 2, 3 and 16 (`LOCKED`).
- **Kind:** resolved.
- **Built:**
  - **Row 1.** Both commands only print. `diff` reads in a `READ ONLY` transaction and
    executes nothing it prints (`src/forze_cli/schema.py`), and the how-to and `--help` require
    a read-only role.
  - **Row 2.** The durable DDL lives in its declaration
    (`src/forze_postgres/adapters/durable/schema.py`); the adapter docstrings point at it, and
    `CONTRIBUTING.md` → Changelog requires a shape change to edit it in the same PR.
  - **Row 3.** The delta is computed from `read_catalog`, never from fixed text
    (`src/forze_postgres/kernel/catalog/owned/diff.py:280`).
  - **Row 16.** See D-310.
- **Evidence:**
  - `tests/integration/test_forze_postgres/test_pg_owned_schema_diff.py:358`, `:373`: the role
    reads what a superuser reads, and cannot write after `SET TRANSACTION READ WRITE`.
  - `tests/unit/test_durable_schema_docs.py`: the page prints the render, and the Postgres
    adapters carry no `CREATE`.
  - `tests/integration/test_forze_postgres/test_pg_owned_schema_diff.py:184`: an index named by
    hand is dropped under that name.
- **Action:** decided.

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

# Unit 33 · RFC 0080 P2a — the store tables

Branch `feat/postgres-owned-store-tables`, cut from `main` after #949. The first slice of RFC
0080 P2 per §12, as the maintainer accepted its plan on 2026-11-24:
- the §5.1 declarations of the other eight store tables, with their config switches;
- structured `since` and `retired_in`, and the declaration-level rule over them;
- `--keep-retired`;
- the integration suites created from the render;
- the page test over every store table.

The plan split P2 into this slice, then `--tenant` with the §5.4 startup step (rows 11, 13
and 14), and then the framework-owned document specs, which wait for an amendment to §5.4.

Rows 1, 2, 3 and 16 (`LOCKED`) hold as written, and D-341 closes them out. Rows 4 to 6, 8, 15
to 17 and 19 to 26 hold as written. Row 24 is departed from by D-333 and row 10 by D-339.
The plan listed D-332 to D-338 before any code was written, with a recommendation each, and
the maintainer accepted them. D-339 answers #950's review of row 10. The rest change no
decision:

- The inbox joins the outbox page, retitled "Outbox and inbox table schema".
- A new `reference/store-schema.md` prints the idempotency, counter, principal-epoch and
  rotating-credential tables. The authn page and the rotating-credentials recipe link to it
  instead of keeping a copy.
- A page's SQL block fenced with a title holds the application's own statements, such as
  partition upkeep, and the page test skips it (`tests/unit/test_store_schema_docs.py:137`).

**Drift count: 0.** Ten entries, D-332 to D-341: eight `spec-gap` (D-332, D-333, D-334,
D-336, D-337, D-338 and D-339 fill gaps or depart, and D-335 settles the claim index by
measurement), one `discovery` (D-340) and one close-out.

## D-332 — Routes that name one table bind it once, with the union of their shapes

- **Touches:** §5.1 (`owned_relations` pairs "each configured relation with the shape for
  that config"); unlisted.
- **Found:** several outbox, inbox, idempotency or counter routes may name one table, each
  with its own config, so one table can have more than one shape. One outbox route with
  `hlc_ordering` and one without, say.
- **Built:**
  - `owned_relations` binds each physical table once. The route is the joined route names,
    and the shape is their union (`src/forze_postgres/execution/deps/owned.py:93`,
    `src/forze_postgres/kernel/catalog/owned/shapes.py:272`).
  - A column one route's switch leaves out stays while another route declares it.
  - A column or an index either side requires is required.
  - Routes that disagree on what the table is are refused as
    `postgres_owned_relation_shared`: another adapter, release, key or partitioning, or one
    column declared two ways.
- **Evidence:** `tests/unit/test_forze_postgres/test_owned_store_schema.py:449`, `:482`,
  `:494`, `:503`.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** `ASSUMED`. Routes that name one table bind it once. Its shape
  is the union of theirs, and two different stores on one table are refused.
- **Action:** decided.

## D-333 — The delivery log is a partitioned table forze declares

- **Touches:** row 24 (`ASSUMED`, accepted: "A relation that is not a plain table is
  refused"), §5.1.
- **Found:** the page has always made the delivery log range-partitioned on
  `published_at`, with no key, and Postgres builds no index `CONCURRENTLY` on a partitioned
  table.
- **Built:**
  - A shape may name `partitioned_by` and declare no primary key
    (`src/forze_postgres/kernel/catalog/owned/shapes.py:211`).
  - `sql` prints `PARTITION BY RANGE` and the `DEFAULT` partition, since without a partition
    every insert fails (`src/forze_postgres/kernel/catalog/owned/render.py:94`, `:102`).
  - The diff accepts a partitioned or a plain table for such a shape, and reads a
    partitioned table's catalog (`src/forze_postgres/kernel/catalog/owned/diff.py:101`,
    `:490`).
  - On a partitioned table, a missing or invalid declared index, or a retired drop, is a
    warning with its statement commented (`:262`, `:293`).
  - A key the application adds to a keyless table is its own.
- **Evidence:**
  - `tests/unit/test_forze_postgres/test_owned_store_schema.py:402`, `:416`, `:428`.
  - `tests/integration/test_forze_postgres/test_pg_owned_schema_diff.py:118`, red on
    Postgres 18 before `read_catalog` read a partitioned table, and `:195`.
- **Class:** `spec-gap`. The page printed the partitioning before code.
- **Proposed row (RFC 0080):** `ASSUMED`. Row 24, plus: a table forze declares partitioned
  is compared as a partitioned or a plain table, and on a partitioned one every index
  statement is a warning.
- **Action:** departed.

## D-334 — Consume storage keeps `processing_at`

- **Touches:** §5.1 ("It drops `processing_at` only when stale reclaim is also off");
  unlisted as a row.
- **Found:** `reclaim_stale_after` is a setting of the relay in `forze_kits`, not of
  `PostgresOutboxConfig`, so the shape cannot see whether reclaim runs.
- **Built:**
  - `storage="consume"` leaves out `published_at` only. `processing_at` stays declared,
    nullable, so adding it back is catalog-only
    (`src/forze_postgres/adapters/store_schema.py:115`, `:118`).
  - The page's consume migration drops `published_at` alone.
- **Why:** dropping the column while reclaim runs fails every pass, and the default relay has
  reclaim on. Keeping a nullable column the relay may not read costs nothing.
- **Evidence:** `tests/unit/test_forze_postgres/test_owned_store_schema.py:321`;
  `tests/integration/test_forze_postgres/test_pg_owned_schema_diff.py:173` adds the column
  back to a 0.24.1 table that followed the old migration.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** `ASSUMED`. `storage="consume"` leaves out `published_at`
  and keeps `processing_at`.
- **Action:** decided.

## D-335 — The claim index is the one that returns the claim in order

- **Touches:** §3 (the docstring's and the page's claim indexes disagree); unlisted.
- **Found:**
  - The docstring printed `(outbox_route, status, created_at)` and, for `hlc_ordering`,
    `(…, hlc, created_at)`.
  - The page printed `(…, available_at, created_at)` and `(…, available_at, hlc, created_at, id)`.
- **Built:**
  - The plain claim declares `(outbox_route, status, created_at)`.
  - `hlc_ordering` declares `(outbox_route, status, hlc, created_at, id)` instead, the
    claim's own order.
  - A tagged table adds the `tenant_id`-leading variant of each.
  - The page's two shapes and the docstring's `hlc` shape are retired in 0.25.0
    (`src/forze_postgres/adapters/store_schema.py:34`, `:44`, `:56`).
- **Why:** measured with `EXPLAIN (ANALYZE, BUFFERS)` of the claim on Postgres 18, over 400k
  rows and 4 routes.
  - `(…, created_at)` reads 95 buffers in steady state and 16 under a backlog, with no sort.
  - The page's index reads 3,353 and 5,303: the `OR` on `available_at` leaves Postgres
    sorting every pending row of the route.
  - For `hlc`, `(…, hlc, created_at, id)` needs no sort, the docstring's needs an
    incremental one, and the page's a full one.
- **Evidence:**
  - `tests/integration/test_forze_postgres/test_pg_owned_schema_diff.py:852` asserts the
    plan has no `Sort`, and fails with the page's index in place.
  - `:173` builds the new indexes and drops the old ones on a 0.24.1 table.
  - The integration suites pass on the new index.
- **Class:** `spec-gap`. The plan named measurement as the way to settle it.
- **Proposed row (RFC 0080):** `ASSUMED`. The outbox claim index is
  `(outbox_route, status, created_at)`, or `(outbox_route, status, hlc, created_at, id)` with
  `hlc_ordering`; the shapes the page and docstring printed are retired.
- **Action:** decided.

## D-336 — A column only a feature reads, with no switch, is always declared

- **Touches:** §5.1 (`required=False`); unlisted.
- **Found:** the idempotency `owner` and the counter `expires_at` are read when present,
  through lazy probes, and no config says whether a deployment uses them.
- **Built:**
  - Both are declared on every config, nullable and not required
    (`src/forze_postgres/adapters/store_schema.py:266`, `:295`).
  - The probes stay (§8).
  - The counter purge index is not declared, since the store's own purge needs none.
- **Evidence:** `tests/unit/test_forze_postgres/test_owned_store_schema.py:185`; the
  integration suites create a table without them with `omit`.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** `ASSUMED`. A column only an opt-in feature reads, with no
  config switch, is declared nullable and not required on every config.
- **Action:** decided.

## D-337 — `since` is optional, `retired_in` required, and the rule is enforced when built

- **Touches:** §5.1 rule 3 ("checked by a unit test over `since`"); unlisted.
- **Built:**
  - A shape names its table's first release. A column or an index names its own only when
    it arrived later, and is printed with it.
  - A `Retired` names `retired_in`.
  - A shape whose later column is `NOT NULL` with no literal default is refused when it is
    built, as is a `since` before the table's or one not `X.Y.Z`
    (`src/forze_postgres/kernel/catalog/owned/shapes.py:45`, `:218`, `:303`).
  - Each value is backfilled from the first tag whose tree holds it.
- **Why:** a refusal at construction catches a bad declaration in every test that builds it,
  not only in the one that walks them.
- **Evidence:** `tests/unit/test_forze_postgres/test_owned_store_schema.py:216`, `:235`,
  `:265`, `:575`, `:582`.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** `ASSUMED`. `since` is optional and `retired_in` required. A
  shape that adds a column unsafely after its first release is refused when it is built.
- **Action:** decided.

## D-338 — `--keep-retired` leaves out the whole retired-index section

- **Touches:** §9 ("In P2, `--keep-retired` leaves drops out"); unlisted.
- **Built:**
  - With `--keep-retired`, no drop, refusal or warning prints for any index with a retired
    shape's keys (`src/forze_postgres/kernel/catalog/owned/diff.py:473`, `:565`).
  - A retired column's note still prints, since it asks nothing.
- **Why:** a refusal that says why an index will not be dropped is noise when nothing is
  dropped, and would keep `--check` at `11`.
- **Evidence:** `tests/unit/test_forze_postgres/test_owned_store_schema.py:560`, `:566`.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** `ASSUMED`. `--keep-retired` prints nothing for any index with
  a retired shape's keys.
- **Action:** decided.

## D-339 — A declared literal carries no cast, and a modifier cast is kept

- **Touches:** row 10 (`ASSUMED`, accepted: "Every cast is kept except two kinds: a cast on
  a literal, …").
- **Found:** in review on #950.
  - A declared `ts > '2024-01-01 12:00:00'::date` normalized to the same tree as a catalog
    `ts > '2024-01-01 12:00:00'::timestamp`, though the first bound is midnight.
  - Postgres 18 folds such a cast into the literal it stores (`'2024-01-01'::date`). It keeps
    a modifier unfolded, though: `'pendingX'::character(7)`, which truncates.
- **Built:**
  - An `OwnedIndex` whose key or predicate casts a literal is refused when built
    (`src/forze_postgres/kernel/catalog/owned/shapes.py:30`, `:132`).
  - A cast on a literal whose type has a modifier is kept
    (`src/forze_postgres/kernel/catalog/owned/matching.py:143`, `:172`).
  - No predicate forze declares casts anything.
- **Evidence:**
  - `tests/unit/test_forze_postgres/test_owned_store_schema.py:279`, `:290`.
  - `tests/unit/test_forze_postgres/test_owned_schema.py:319`, `:320`, which matched before
    the change.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** `ASSUMED`. Row 10, narrowed: a declared literal carries no
  cast, and a catalog cast on a literal is dropped only when its type has no modifier.
- **Action:** departed.

## D-340 — `read_catalog` read nothing of a partitioned table

- **Touches:** D-333.
- **Found:** a fresh render read back on Postgres 18 refused every column of the delivery
  log. `read_catalog` returned early for any kind but `table`.
- **Built:** a partitioned table's columns, key and indexes are read too
  (`src/forze_postgres/kernel/catalog/owned/diff.py:101`).
- **Evidence:** `tests/integration/test_forze_postgres/test_pg_owned_schema_diff.py:118`, red
  before the change.
- **Class:** `discovery`.
- **Proposed row (RFC 0080):** D-333's row covers it.
- **Action:** decided.

## D-341 — Close-out: no DDL runs, the declaration is the copy, the delta is live, names are quoted

- **Touches:** rows 1, 2, 3 and 16 (`LOCKED`).
- **Kind:** resolved.
- **Built:**
  - **Row 1.** The store tables are only printed. `diff` still reads in one `READ ONLY`
    transaction and executes nothing.
  - **Row 2.** The store DDL lives in its declarations
    (`src/forze_postgres/adapters/store_schema.py:86`). The adapters' docstrings point at
    them, and `CONTRIBUTING.md` → Changelog requires a shape change to edit them, with
    `since`.
  - **Row 3.** The delta is computed from `read_catalog`, partitioned tables included.
  - **Row 16.** Every store identifier goes through `quote_ident`, through the P1 renderer.
- **Evidence:**
  - `tests/unit/test_store_schema_docs.py:89`, `:101`: the pages print the render.
  - `tests/unit/test_store_schema_docs.py:127`: the adapters carry no `CREATE TABLE`.
  - `tests/integration/test_forze_postgres/test_pg_owned_schema_diff.py:173`: a 0.24.1
    database converges.
- **Action:** decided.

**Drift count: 0.** Unit 33 holds ten entries, D-332 to D-341: eight `spec-gap`, one
`discovery` and one close-out.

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

# Unit 35 · RFC 0080 P2b — `--tenant` and the startup step

Branch `feat/postgres-owned-schema-startup`, cut from `main` after #951. The second slice of
P2 (row 38), as the maintainer accepted its plan on 2026-11-24: repeated `--tenant` (row 11)
and the §5.4 startup step (rows 13 and 14).

- Row 11 (`OPEN`) is decided by D-350 and row 13 (`OPEN`) by D-351.
- Row 14 (`ASSUMED`) is departed from by D-352, a departure the maintainer accepted with the
  plan.
- D-353 fills the gap the step's grading leaves.
- Row 1 (`LOCKED`) holds, and D-354 closes it out for the step.

**Drift count: 0.** Five entries, D-350 to D-354: three `spec-gap` (D-350, D-351 and D-353),
one departure the plan recorded (D-352, `spec-gap`) and one close-out.

## D-350 — `--tenant` binds a tenant-scoped relation once per tenant

- **Touches:** row 11 (`OPEN`).
- **RFC said:** a repeated `--tenant`, or a tenant source; `--tenant` is the minimum.
- **Built:**
  - `forze schema sql` and `diff` take a repeated `--tenant UUID`
    (`src/forze_cli/schema.py:69`, `:128`, `:141`).
  - `resolve_owned_relations(deps, tenants=...)` calls each resolver for each tenant. It
    awaits a resolver that returns an awaitable, as the adapters do through `resolve_value`
    (`src/forze_postgres/execution/deps/owned.py:190`).
  - The route carries the tenant, `counters.orders[<tenant>]`, and tenants whose resolver
    names one table bind it once.
  - An id that is not a UUID is a usage error (`2`), a tenant given twice binds once, and a
    resolver's configuration error exits `78`.
  - `owned_relations` stays synchronous and still skips a resolver.
  - No tenant source: the command reads only the deps module, and a source would need the
    tenancy plane's runtime.
- **Evidence:** `tests/unit/test_forze_postgres/test_owned_schema_startup.py:210`;
  `tests/unit/test_forze_cli/test_schema_command.py:98`, `:115`.
- **Class:** `spec-gap`. Row 11 left it to execution.
- **Proposed row (RFC 0080):** `ASSUMED`. A repeated `--tenant` binds each tenant-scoped
  relation once per tenant through the resolver, awaited where it returns an awaitable; there
  is no tenant source.
- **Action:** decided.

## D-351 — The opt-in is `PostgresLifecycleModule(owned_schema=...)`

- **Touches:** row 13 (`OPEN`).
- **Built:**
  - `PostgresLifecycleModule` takes `owned_schema: OwnedRelations | None` and
    `owned_schema_step_name`, default `postgres_owned_schema_validate`
    (`src/forze_postgres/execution/lifecycle/module.py:82`, `:85`).
  - The application passes `owned_relations(deps)` over the deps module it wires, as it
    passes `schema_specs`.
  - The step is `postgres_owned_schema_validation_lifecycle_step(name, *, relations)`
    (`src/forze_postgres/execution/lifecycle/owned_schema.py:156`), requiring the client
    capability.
  - With an introspector partition key and no tenant at startup, the step is skipped, as
    the document step is (`:130`).
  - A tenant-scoped relation is skipped with a warning.
- **Evidence:** `tests/unit/test_forze_postgres/test_owned_schema_startup.py:171`.
- **Class:** `spec-gap`. Row 13 left it to execution.
- **Proposed row (RFC 0080):** `ASSUMED`. The opt-in is
  `PostgresLifecycleModule(owned_schema=owned_relations(deps))`, mirroring `schema_specs`.
- **Action:** decided.

## D-352 — The step also refuses whatever makes the adapter's writes fail

- **Touches:** row 14 (`ASSUMED`): refuse a missing table, a missing required column, a type
  mismatch or a missing required index, and warn on everything else.
- **Found:** in planning, before code. Under row 14 alone, a table that breaks every write
  would start, and the application would fail on its first write:
  - a key on other columns, or a deferrable one;
  - a unique index that breaks a conflict target;
  - a column `NOT NULL` where the adapter writes `NULL`;
  - a relation that is not a table;
  - a partitioned table with no partition.
- **Built:** those refuse too, beside row 14's four
  (`src/forze_postgres/execution/lifecycle/owned_schema.py:30`). A narrower column, a
  loosened `NOT NULL`, an optional column or a recommended index missing, a running build
  and a retired index only warn. The maintainer accepted this departure with the P2b plan on
  2026-11-24.
- **Evidence:** `tests/unit/test_forze_postgres/test_owned_schema_startup.py:104`;
  `tests/integration/test_forze_postgres/test_pg_owned_schema_startup.py:66`, `:78`, `:91`,
  `:115` on Postgres 18.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** Row 14, widened: the step refuses whatever makes the adapter's
  reads or writes fail, and warns about the rest.
- **Action:** departed.

## D-353 — The step grades the diff's blocks by a finding code

- **Touches:** §5.4 ("runs the §5.3 comparison"); unlisted.
- **Found:** the diff's output is text for a person. The step has to tell a required index
  from a recommended one, and a refusal that breaks writes from one that does not, which the
  printed text does not say reliably.
- **Built:**
  - Each block carries a `finding` code (`src/forze_postgres/kernel/catalog/owned/render.py:34`),
    set where the diff makes it.
  - The step refuses on the codes in `REFUSED_FINDINGS` and on a missing table, and warns with
    each other block's first line (`owned_schema.py:76`).
  - A test keeps every refused code one the diff sets.
- **Evidence:** `tests/unit/test_forze_postgres/test_owned_schema_startup.py:160`.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** `ASSUMED`. The startup step and the diff share one comparison;
  the step grades its blocks by a finding code, not by their text.
- **Action:** decided.

## D-354 — Close-out: the startup step executes nothing

- **Touches:** row 1 (`LOCKED`).
- **Kind:** resolved.
- **Built:** the step reads the catalog through the application's introspector and raises
  or logs. It executes no statement the diff would print
  (`src/forze_postgres/execution/lifecycle/owned_schema.py:105`).
- **Evidence:** `tests/integration/test_forze_postgres/test_pg_owned_schema_startup.py:66`:
  a missing table is refused, not created.
- **Action:** decided.

**Drift count: 0.** Unit 35 holds five entries, D-350 to D-354: four `spec-gap` and one
close-out.

# Unit 36 · RFC 0080 P2b review — what the startup step reads, and when

Branch `feat/postgres-owned-schema-startup` (#953): fixes from the PR's review.
- D-355 narrows rows 23 and 25, the column comparison.
- D-356 extends row 14.
- D-357 and D-358 settle when and how the step reads the catalog.

One review suggestion was declined: a narrower column refusing startup, against row 14 as
the maintainer accepted it on 2026-11-25, under which a narrower column warns and the diff
still exits `11`.

**Drift count: 0.** Four entries, D-355 to D-358, all `spec-gap`.

## D-355 — A column's width and its nullability are reported apart

- **Touches:** rows 23 and 25 (`ASSUMED`, accepted).
- **Found:** in review on #953. A nullable column found narrower and `NOT NULL`, such as
  `idempotency_key varchar(36) NOT NULL`, returned only the width finding, which startup
  grades as a warning. Every keyless `enqueue` then fails on the `NULL` it writes.
- **Built:** the column comparison returns a type-family refusal alone, or else a width
  finding and a nullability finding, each on its own
  (`src/forze_postgres/kernel/catalog/owned/diff.py:196`).
- **Evidence:** `tests/unit/test_forze_postgres/test_owned_schema_startup.py:235`, red before
  the change.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** Rows 23 and 25, plus: a column narrower than declared is also
  checked for nullability.
- **Action:** decided.

## D-356 — A required index still being built refuses startup

- **Touches:** row 14 (`ASSUMED`, amended 2026-11-25), row 17.
- **Found:** in review on #953. A required index invalid under a running build was graded a
  warning. `ON CONFLICT` never infers an invalid index, so the adapter's writes fail until
  the build ends.
- **Built:** such an index's finding is `required_index_building`, which refuses; a
  recommended one still building only warns (`src/forze_postgres/kernel/catalog/owned/diff.py:285`,
  `src/forze_postgres/execution/lifecycle/owned_schema.py:37`). The diff still prints
  nothing for it, as row 17 says.
- **Evidence:** `tests/unit/test_forze_postgres/test_owned_schema_startup.py:254`, red before
  the change.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** Row 14, plus: a required index still being built refuses.
- **Action:** decided.

## D-357 — The partition is checked before the first catalog read

- **Touches:** D-351 (accepted as row 13), which skips the step without a partition.
- **Found:** in review on #953. With a routed client and no tenant at startup, `find_relation`,
  uncached, went to the client before anything checked the partition. The client refused
  with `tenant_required`, so the intended skip never ran and startup failed.
- **Built:**
  - `PostgresIntrospector.require_partition()` checks the partition, and `find_relation`
    calls it like the cached reads (`src/forze_postgres/kernel/catalog/introspect/introspector.py:189`).
  - The step calls it before opening any connection, then skips
    (`src/forze_postgres/execution/lifecycle/owned_schema.py:132`).
- **Evidence:** `tests/unit/test_forze_postgres/test_owned_schema_startup.py:329`: the check
  is skipped with no transaction opened.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** Row 13, plus: without the introspector's partition, the step
  is skipped before any read.
- **Action:** decided.

## D-358 — Startup reads the catalog in one snapshot

- **Touches:** row 24 (`ASSUMED`, accepted: "one diff reads one snapshot").
- **Found:** in review on #953. The step read each relation in separate queries, so a
  migration running beside startup could be seen half applied and refuse a deploy that would
  have passed a moment later.
- **Built:** the step reads every relation in one `READ ONLY`, `REPEATABLE READ` transaction,
  as `forze schema diff` does (`src/forze_postgres/execution/lifecycle/owned_schema.py:49`).
- **Evidence:** `tests/unit/test_forze_postgres/test_owned_schema_startup.py:302`.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** Row 24's one snapshot, extended to the startup step.
- **Action:** decided.

**Drift count: 0.** Unit 36 holds four entries, D-355 to D-358, all `spec-gap`.

## D-359 — A required index rebuilt beside a valid one only warns

- **Touches:** D-356 (this unit), which it narrows.
- **Found:** in review on #953. D-356 refused startup whenever a required index was invalid
  while a build may be running, even with a valid match beside it. During a
  `CREATE INDEX CONCURRENTLY` that replaces an index, the old one still serves `ON CONFLICT`,
  so a working application could not restart.
- **Built:** the finding is `required_index_building` only when no valid index matches;
  otherwise it is `index_building`, a warning
  (`src/forze_postgres/kernel/catalog/owned/diff.py:287`).
- **Evidence:** `tests/unit/test_forze_postgres/test_owned_schema_startup.py:279`, red before
  the change.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** D-356's row, narrowed: a required index still being built
  refuses only when no valid index matches it.
- **Action:** decided.

**Drift count: 0.** Unit 36 holds five entries, D-355 to D-359, all `spec-gap`.

# Unit 37 · RFC 0080 P2c — the framework-owned document tables

Branch `feat/postgres-owned-document-tables`, cut from `main` after #953. The third slice of
P2 (row 38): §5.7's document tables, with the width marker (row 32) and the index declaration
(row 34) the maintainer accepted on 2026-11-25.

- Rows 27 to 31, 35 and 37 (`ASSUMED`) hold, filled in by D-360 to D-364, D-369 and D-370;
  row 36 holds by construction (D-361).
- Rows 32 and 34 (`ASSUMED`, accepted) are built by D-365 and D-366.
- Row 4 (`ASSUMED`) is departed from by D-367, and row 33 (`ASSUMED`) narrowed by D-368.
- Row 1 (`LOCKED`) holds, and D-371 closes it out for the document tables.

**Drift count: 0.** Twelve entries, D-360 to D-371: ten `spec-gap`, one departure (D-367,
`spec-gap`) and one close-out.

## D-360 — The table is derived from the validator's schema spec

- **Touches:** row 27 (`ASSUMED`).
- **Built:**
  - `document_shape(spec)` renders a `PostgresDocumentSchemaSpec`, the object the startup
    validator reads, as an `OwnedRelationShape`
    (`src/forze_postgres/kernel/catalog/owned/documents.py:411`). The store tables' render
    and diff then take it unchanged.
  - The schema spec gains the spec's `sealed_fields` and `required_indexes`, set where it is
    built.
  - `postgres_document_schema_spec_for_binding` moves to
    `src/forze_postgres/execution/deps/document_binding.py:17`, so `owned_relations` can
    build one without importing the lifecycle package, which imports `owned.py`. The
    lifecycle package and `forze_postgres` still export it.
- **Evidence:** `tests/unit/test_forze_postgres/test_owned_document_schema.py:101` runs the
  validator's required-column, type and nullability checks over every framework spec's
  render, tenant-aware and not; `tests/integration/test_forze_postgres/test_pg_owned_document_tables.py:58`
  creates every table from `render_sql` and runs the whole document step, with no warning,
  then the diff, which prints nothing.
- **Class:** `spec-gap`. The row named the renderer, not its home.
- **Action:** decided.

## D-361 — `owned_relations` keeps the document tables apart

- **Touches:** rows 28 and 36 (`ASSUMED`), row 11 (`ASSUMED`).
- **Built:**
  - `owned_relations(deps, *, specs=None)` and `resolve_owned_relations(..., specs=None)`
    take a `SpecRegistry` or `FrozenSpecRegistry`
    (`src/forze_postgres/execution/deps/owned.py:288`, `:318`).
  - The document tables land in `OwnedRelations.documents` (`:71`), not `bound`, and
    `tables` (`:79`) gives both. The startup step reads `bound`, so row 36 holds by
    construction rather than by a filter.
  - A document table and a store table on one relation are refused as
    `postgres_owned_relation_shared`: their shapes name different owners.
  - A route whose read, write or history relation is a resolver is skipped. With
    `--tenant`, each is resolved per tenant (`:271`), as row 11 binds a store relation.
- **Evidence:** `tests/unit/test_forze_postgres/test_owned_document_schema.py:447`, `:469`,
  `:492`.
- **Class:** `spec-gap`. Row 28 named the input, not the output's shape.
- **Proposed row (RFC 0080):** `ASSUMED`. Document tables are bound into their own
  `OwnedRelations.documents`; the startup step reads only the store tables. A tenant-scoped
  document route binds per tenant, as a store relation does.
- **Action:** decided.

## D-362 — The contribution helpers, and progress's outbox

- **Touches:** row 28 (`ASSUMED`).
- **Built:**
  - `audit_spec_contributions(spec)`
    (`src/forze_kits/integrations/audit/inventory.py:16`).
  - `realtime_document_contributions(*, mailbox=None, cursor=None)`, refusing an empty call
    as `realtime_document_contributions_empty`, as progress's does
    (`src/forze_kits/integrations/realtime/inventory.py:18`).
  - `StoredFileKitSpec.document_contributions()` catalogues the document only
    (`src/forze_kits/domain/stored_file/spec.py:130`). The kit's search and outbox specs are
    the application's, and it registers them.
  - `progress_spec_contributions` registers both halves as `FRAMEWORK`, its outbox route
    too (`src/forze_kits/integrations/progress/inventory.py:67`, `:70`): forze ships that
    spec as well, and the source is provenance only.
- **Evidence:** `tests/unit/test_forze_kits/integrations/test_framework_document_contributions.py:29`,
  `:35`, `:56`; `tests/unit/test_forze_kits/integrations/test_progress_kit.py`, the
  `TestSpecContributions` class.
- **Class:** `spec-gap`. The row named the specs, not the helpers or the outbox.
- **Action:** decided.

## D-363 — `--specs` loads either registry

- **Touches:** row 29 (`ASSUMED`).
- **Built:** `--specs MODULE:ATTR` on both commands (`src/forze_cli/schema.py:71`, `:137`).
  A reference that does not load, or names neither registry, exits `78`, as a bad `--deps`
  does, and so does a framework spec whose table cannot be printed. `sql` and `diff` print
  `relations.tables` (`:232`, `:390`).
- **Evidence:** `tests/unit/test_forze_cli/test_schema_command.py:116`, `:147`.
- **Class:** `spec-gap`. Exit codes for a bad `--specs` were unstated.
- **Action:** decided.

## D-364 — What "model order" and "a literal default" mean

- **Touches:** rows 30 and 31 (`ASSUMED`).
- **Built** (`src/forze_postgres/kernel/catalog/owned/documents.py:175`, `:224`):
  - The fields are the domain model's in pydantic's field order, then the create and update
    commands' own, then materialized fields by name. A model field named `tenant_id` on a
    tenant-aware route is the tenant column.
  - `EmailStr` and a `Literal` of strings are `text`; a `Literal` of anything else, a `set`
    and a union of several types are refused. `tuple[X, ...]` is an array like `list[X]`; a
    fixed-length tuple is `jsonb`.
  - An empty `list`, `tuple` or `dict`, as a factory or a value, is `DEFAULT '{}'`, or
    `'[]'` for a list stored as `jsonb`. A number whose text is not a plain literal renders
    no default.
  - A sealed field is `text` with no default: a plaintext default would read back as a
    value that never decrypts (`:307`).
- **Evidence:** `tests/unit/test_forze_postgres/test_owned_document_schema.py:235`, `:240`,
  `:298`, `:317`, `:340`.
- **Class:** `spec-gap`.
- **Action:** decided.

## D-365 — `Int64`, adopted by the packed HLC and the file size

- **Touches:** row 32 (`ASSUMED`, accepted 2026-11-25).
- **Built:**
  - `IntWidth(bits)`, `Int64 = Annotated[int, IntWidth(64)]` and `int_width(annotation,
    metadata)` in `forze.base.primitives` (`src/forze/base/primitives/numeric.py:15`, `:27`,
    `:31`). Pydantic ignores the marker.
  - The mailbox's and the cursors' `hlc` fields adopt it
    (`src/forze_kits/integrations/realtime/mailbox.py:142`).
  - So do the stored-file `size` fields (`src/forze_kits/domain/stored_file/models.py:45`):
    a file past 2 GiB overflows `integer`. The row named only the packed HLC.
- **Evidence:** `tests/unit/test_forze_postgres/test_owned_document_schema.py:163`, `:171`;
  `tests/unit/test_forze/base/primitives/test_numeric.py`, `TestIntWidth`. The mailbox suite
  now runs against the render (`tests/integration/test_forze_postgres/test_pg_realtime_mailbox.py`).
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** Row 32, extended: a size in bytes is annotated `Int64` too.
- **Action:** decided.

## D-366 — `DocumentSpec.required_indexes`

- **Touches:** row 34 (`ASSUMED`, accepted 2026-11-25).
- **Built:**
  - `DocumentIndex(fields, unique=False, skip_null=False)`
    (`src/forze/application/contracts/document/value_objects.py:135`) and
    `DocumentSpec.required_indexes` (`src/forze/application/contracts/document/specs.py:701`).
    A field the write domain model does not store, or a spec with no write side, is refused
    as `document_index_invalid` (`:1152`).
  - Identity declares the unique `username` and the principal-role binding's
    `(principal_id, role_id, scope_tenant_id)`
    (`src/forze_identity/authn/application/specs.py:69`,
    `src/forze_identity/authz/application/specs.py:123`).
  - Not built: no store keeps the index, the mock included, and the validator does not
    report one missing. Both are the row's "may". An application spec's required unique
    index still draws the undeclared-index warning, since the mock does not keep it.
- **Evidence:** `tests/unit/test_forze/application/contracts/test_document_required_indexes.py:41`,
  `:57`, `:64`; `tests/unit/test_forze_postgres/test_owned_document_schema.py:178`.
- **Class:** `spec-gap`.
- **Action:** decided.

## D-367 — A declared index may count NULL as one value

- **Touches:** row 4 (`ASSUMED`): a declared index matches one with "nulls distinct"; row 26.
- **Found:** the role binding's required index counts a `NULL` tenant as one value. Under
  row 4 no catalog index could match it, so the diff would print it forever.
- **Built:**
  - `OwnedIndex.nulls_not_distinct` (`src/forze_postgres/kernel/catalog/owned/shapes.py:135`),
    rendered as `NULLS NOT DISTINCT` (`render.py:163`). A unique index over a nullable key
    takes it unless it skips nulls, as the validator reads a guarantee.
  - The matcher compares nulls as declared (`matching.py:417`), and the conflict check does
    not refuse a `NULLS NOT DISTINCT` index for a target that declares it (`:455`).
- **Evidence:** `tests/unit/test_forze_postgres/test_owned_document_schema.py:560`, `:566`.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** Row 4, amended: nulls compare as declared, distinct unless the
  index says `NULLS NOT DISTINCT`.
- **Action:** departed.

## D-368 — Which uniqueness a plain index keeps

- **Touches:** row 33 (`ASSUMED`).
- **Built** (`src/forze_postgres/kernel/catalog/owned/documents.py:343`):
  - A `UniqueTogether` with a `where` or `holds="commit"` is refused at render too (`:351`):
    the filter has no SQL rendering, and a deferred uniqueness needs a constraint. No
    framework spec declares a guarantee today.
  - A required index leads with `tenant_id` on a tenant-aware route, as a guarantee does
    (`:333`).
  - A route's `conflict_target` other than `id` renders a required unique index, which the
    validator's conflict-target check requires.
  - A guarantee and a required index over the same keys render one index.
- **Evidence:** `tests/unit/test_forze_postgres/test_owned_document_schema.py:348`, `:359`,
  `:365`, `:381`, `:408`.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** Row 33, narrowed: an unfiltered `UniqueTogether` that holds
  after every write renders as a required unique index; any other guarantee is refused.
- **Action:** decided.

## D-369 — History is refused, and the bookkeeping note prints as a comment

- **Touches:** row 35 (`ASSUMED`).
- **Built:**
  - A spec with history enabled is refused at render (`documents.py:423`) rather than
    printed without its history table.
  - `OwnedRelationShape.notes` (`shapes.py:235`) print above the `CREATE TABLE`, in `sql`
    and in a diff that creates the table (`render.py:175`). `bookkeeping_strategy="database"`
    sets one (`documents.py:80`).
- **Evidence:** `tests/unit/test_forze_postgres/test_owned_document_schema.py:390`, `:420`.
- **Class:** `spec-gap`.
- **Action:** decided.

## D-370 — The pages print the render, and the suites create it

- **Touches:** row 37 (`ASSUMED`); `since` (row 44).
- **Built:**
  - The identity recipe, the audit page and the progress page print the render under
    `app.`. Their access-pattern indexes and migrations move to titled blocks, which the page
    test skips as the store pages' test does.
  - The recipe names the session table `authn_token_sessions`, binds `("app", name)`, and its
    mapping table lists only types of the rendered type's family.
  - The audit and realtime mailbox suites create their tables from the render, through
    `tests/support/owned_schema.py:create_document_table`.
  - A derived table's `since` is `0.25.0`, the first release that declares it
    (`documents.py:49`). Its columns carry none: each is the spec's in the installed release.
- **Evidence:** `tests/unit/test_document_schema_docs.py:81`, `:93`, `:99`, `:113`, `:118`;
  `tests/integration/test_forze_authn/test_pg_identity_docs_ddl.py`.
- **Class:** `spec-gap`.
- **Action:** decided.

## D-371 — Close-out: forze prints the document tables and runs nothing

- **Touches:** row 1 (`LOCKED`).
- **Kind:** resolved.
- **Built:** the document tables go through the store tables' render and diff. Nothing new
  executes DDL; the integration test creates the tables itself, from the printed SQL.
- **Evidence:** `tests/integration/test_forze_postgres/test_pg_owned_document_tables.py:58`.
- **Action:** decided.

**Drift count: 0.** Unit 37 holds twelve entries, D-360 to D-371: ten `spec-gap`, one
departure and one close-out.

# Unit 38 · RFC 0080 P2c review — ciphertext columns, registration order and keys

Branch `feat/postgres-owned-document-tables` (#954): fixes from the PR's review.

- Row 31 (`ASSUMED`) is narrowed by D-372 and D-375.
- Row 28 (`ASSUMED`) is extended by D-374, a change to the core registry.
- D-373 refines D-361's proposed row, and D-376 extends row 34.
- Row 16 (`LOCKED`) holds, and D-377 closes it out for document index keys.

**Drift count: 0.** Six entries, D-372 to D-377: five `spec-gap` and one close-out.

## D-372 — A sealed field is ciphertext at render and at startup

- **Touches:** row 31 (`ASSUMED`): "an encrypted field is `text`".
- **Found:** in review. The render printed a sealed field as `text`, but startup validation
  still checked the field's own type, so an audit table with sealed `metadata` refused to
  boot. A sealed field whose annotation the type table has no row for was refused at render,
  and a read-only binding passed no sealed fields to validation.
- **Built:**
  - The render takes a sealed field as `text`, nullable from its annotation, before the type
    table (`src/forze_postgres/kernel/catalog/owned/documents.py:318`).
  - Validation takes a sealed field's column as ciphertext, on the read and the write
    relation: text or JSON, never an array (`validate_schema_types.py:43`, `:135`). Both
    bindings pass the sealed fields (`execution/deps/document_binding.py:43`).
- **Evidence:** `tests/unit/test_forze_postgres/test_owned_document_schema.py`, the sealed
  specs in `test_every_framework_table_passes_the_validators_column_checks` and
  `test_a_binding_carries_the_sealed_fields_to_validation`;
  `tests/integration/test_forze_postgres/test_pg_owned_document_tables.py::test_a_sealed_field_rendered_as_text_validates`.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** Row 31, narrowed: a sealed field is `text` whatever its
  annotation, and startup accepts a text or JSON column for it.
- **Action:** decided.

## D-373 — Document tables are told apart by the table they name

- **Touches:** D-361's proposed row.
- **Found:** in review. Tenants whose resolver names one document table bind it under a joined
  label, which matched no route, so the table landed among the store tables.
- **Built:** `_bind` classifies a document table by its `(schema, name)`
  (`src/forze_postgres/execution/deps/owned.py:139`).
- **Evidence:** `test_owned_document_schema.py::test_tenants_whose_resolver_names_one_table_bind_one_document_table`.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** D-361's row, refined: a document table is one a framework
  document route names, however many routes or tenants name it.
- **Action:** decided.

## D-374 — A `FRAMEWORK` registration wins over another source's

- **Touches:** row 28 (`ASSUMED`).
- **Found:** in review. `SpecRegistry.register_entry` kept the first registration's source for
  an equal spec, so an application that registered a framework spec itself before merging
  forze's contribution lost `FRAMEWORK`, and `--specs` left its table out with nothing said.
- **Built:** a `FRAMEWORK` registration of an equal spec replaces another source's
  (`src/forze/application/contracts/inventory/registry.py:126`, `:163`). Disposition and
  identity must still agree. A change to a core contract.
- **Evidence:** `tests/unit/test_forze_kits/integrations/test_framework_document_contributions.py::test_the_framework_source_holds_whichever_registration_comes_first`.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** Row 28, extended: a `FRAMEWORK` registration replaces another
  source's for an equal spec, whatever the merge order.
- **Action:** decided.

## D-375 — A `jsonb` column's scalar default is JSON

- **Touches:** row 31 (`ASSUMED`).
- **Found:** in review. `state: Any = "pending"` printed `DEFAULT 'pending'` on a `jsonb`
  column, which Postgres refuses at `CREATE TABLE`.
- **Built:** a scalar default on a `jsonb` column is JSON-encoded, enum values unwrapped, and
  one JSON cannot hold, such as NaN, prints none (`documents.py:258`).
- **Evidence:** `test_owned_document_schema.py::test_a_scalar_default_on_a_jsonb_column_is_json`.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** Row 31, narrowed: a literal default on a `jsonb` column is
  printed as JSON.
- **Action:** decided.

## D-376 — A required index may name a materialized field

- **Touches:** row 34 (`ASSUMED`).
- **Built:** a materialized computed field counts as stored for `required_indexes`
  (`src/forze/application/contracts/document/specs.py:1172`). `int_width` reads
  `Int64 | None` through the union (`src/forze/base/primitives/numeric.py:43`), as its
  docstring said.
- **Evidence:** `tests/unit/test_forze/application/contracts/test_document_required_indexes.py::test_a_materialized_field_may_be_indexed`;
  `tests/unit/test_forze/base/primitives/test_numeric.py`, `TestIntWidth`.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0080):** Row 34, extended: a required index may name a materialized
  field.
- **Action:** decided.

## D-377 — Close-out: document index keys are quoted

- **Touches:** row 16 (`LOCKED`).
- **Kind:** resolved.
- **Found:** in review. A document index printed its keys bare: `(order)` is a syntax error,
  and `(user)` indexes `CURRENT_USER`.
- **Built:** document index keys go through `quote_ident` as their columns do
  (`documents.py:355`). The diff reads a key's column past its quotes, direction and `NULLS`
  clause before it looks for its nullability (`matching.py:363`, `quoting.py:64`), which also
  catches a `NULLS NOT DISTINCT` index over a nullable `name DESC` target.
- **Evidence:** `test_pg_owned_document_tables.py::test_a_field_named_for_a_keyword_is_quoted_in_its_index`
  on Postgres 18;
  `test_owned_document_schema.py::test_a_unique_index_counting_nulls_breaks_a_descending_nullable_target`.
- **Action:** decided.

**Drift count: 0.** Unit 38 holds six entries, D-372 to D-377: five `spec-gap` and one
close-out.

# Unit 39 · RFC 0079 P2 — the audit trail

Branch `feat/audit-invocation-surface`, cut from `main` after #955. P2 as §12 plans it: §5.6,
tests 9 to 12, the audit and CLI docs, and the RFC 0060 row decision 15 planned.

- Rows 11 to 13 (`LOCKED` and `ASSUMED`) hold; D-378 and D-379 fill in what they leave open.
- Rows 1 and 2 (`LOCKED`) hold, and D-380 closes them out for the audit row.

**Drift count: 0.** Three entries, D-378 to D-380: two `spec-gap` and one close-out.

## D-378 — `forze schema diff` prints the migration

- **Touches:** row 13 (`LOCKED`): a required migration, with the SQL in the changelog and the
  docs.
- **Found:** RFC 0080 P2c (#954) made the audit table a framework-owned document table after
  this RFC was written, so `forze schema sql --specs` renders it from `AuditDoc`.
- **Built:** the three fields join the models (`src/forze_kits/integrations/audit/record.py:39`,
  `:54`, `:90`), so the render gains the nullable columns with no hand-written DDL, and
  `forze schema diff --specs` prints their `ADD COLUMN`s. The audit page's SQL is the render,
  checked by `tests/unit/test_document_schema_docs.py`, and keeps the hand-written `ALTER TABLE`
  in a titled block. The changelog points at the diff rather than restating the SQL.
- **Evidence:** `tests/integration/test_forze_postgres/test_pg_audit_trail.py:359`: a table
  without the columns is refused at startup, naming them.
- **Class:** `spec-gap`.
- **Action:** decided.

## D-379 — The MongoDB test writes through the document port

- **Touches:** test 11.
- **Found:** the audit port records inside a transaction scope on its route, which on Mongo
  needs a replica set, and the claim under test is the collection's, not the hook's.
- **Built:** the first MongoDB audit test writes two rows through the trail's document port,
  strips the fields from one as a pre-P2 row lacks them, and reads both back
  (`tests/integration/test_forze_mongo/test_mongo_audit_trail.py:29`). The hook's half is
  proven on the mock and Postgres.
- **Class:** `spec-gap`.
- **Action:** decided.

## D-380 — Close-out: the row reads the invocation, and nothing reads the row's surface

- **Touches:** rows 1 and 2 (`LOCKED`).
- **Kind:** resolved.
- **Built:** `Audited.entry` reads `ctx.inv_ctx.get_metadata()` beside the identity, never the
  arguments (`src/forze/application/hooks/audit/plans.py:134`), and records `unknown` with no
  ids when nothing is bound. No framework hook, guard or policy reads `AuditEntry.surface`.
- **Evidence:** `tests/unit/test_forze_kits/integrations/test_audit_trail.py:334`,
  `TestTheSurface`: a payload naming a surface and ids is ignored.
- **Action:** decided.

**Drift count: 0.** Unit 39 holds three entries, D-378 to D-380: two `spec-gap` and one
close-out.

# Unit 40 · RFC 0039 — the proposal kit

Branch `feat/proposal-kit`, stacked on the amendment that settled §7 Q1 (#958). §5.1 as
amended: the collection over the application's models, its contribution, and `request`, `run`
and `decide` as operations, built against a deterministic proposer and then a model-backed one.

- Rows 9–17 (`ASSUMED`) hold; D-381 to D-384, D-386 and D-387 fill in what they leave open.
- Row 6 (`LOCKED`) holds, and D-385 closes it out without the `factories.py` §5 sketched.

**Drift count: 0.** Seven entries, D-381 to D-387: five `spec-gap`, one of them a departure
(D-383), one `discovery` and one close-out.

## D-381 — The collection is generic over the application's two models

- **Touches:** row 13 (`ASSUMED`): evidence and confidence per item, typed by the application.
- **Built:** `proposal_spec(name, *, change=, evidence=)` returns a `ProposalSpec` holding a
  `DocumentSpec` over pydantic generic models, `ProposalDoc[C, E]` and its siblings
  (`src/forze_kits/integrations/proposal/record.py:168`). Pydantic caches each
  parametrization, so two specs over the same models are one spec in a registry.
- **Evidence:** `tests/unit/test_forze_kits/integrations/test_proposal_kit.py`,
  `test_two_specs_over_the_same_models_are_one_spec`;
  `tests/integration/test_forze_postgres/test_pg_proposal_kit.py`: the items round-trip
  through `jsonb` into the application's models.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0039):** `ASSUMED`. The collection is a `ProposalSpec` over pydantic
  generic models parametrized by the application's change and evidence models.
- **Action:** decided.

## D-382 — `run` is a no-op on a proposal it already ran, and any proposer failure fails it

- **Touches:** row 16 (`ASSUMED`).
- **Built:** a proposal no longer `pending` is returned unchanged, so a retried worker writes
  nothing (`handlers.py:146`). An exception from the proposer, or items sharing a key or
  proposing and asking nothing (`proposal_items_invalid`, `:100`), fails the proposal with the
  error's last 2,000 characters (`:157`). A verdict the proposer hands in is reset to `pending`.
- **Evidence:** `test_proposal_kit.py`, `TestRequestAndRun`.
- **Class:** `spec-gap`.
- **Action:** decided.

## D-383 — `decide` stores the verdicts before the effect, in one transaction

- **Touches:** row 15 (`ASSUMED`): the verdicts and the accept effect land together.
- **Found:** the order inside the transaction was unstated. Storing the verdicts first, at the
  revision read, makes a concurrent second decision fail before its effect runs.
- **Built:** the `decide` operation is bound in a transaction on the kit's `tx_route`
  (`kit.py:143`). It updates the proposal at the revision it read, then runs `on_accept` with
  the decided proposal and its accepted items. An effect that raises rolls the verdicts back. A
  decision that loses a race fails the document's revision check (`revision_mismatch`) rather
  than `proposal_decided`, which a later read gets.
- **Evidence:** `test_proposal_kit.py`, `test_an_effect_that_fails_rolls_the_verdicts_back`; `test_pg_proposal_kit.py`,
  `test_an_effect_that_fails_leaves_the_proposal_open`, on Postgres.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0039):** Row 15, extended: the verdicts are stored first, at the
  revision read, and the effect runs after them in the same transaction.
- **Action:** departed.

## D-384 — The decider is who acted

- **Touches:** row 12 (`ASSUMED`) and §2's "acceptance requires a principal".
- **Built:** `decide` refuses with no authenticated principal (`proposal_principal_required`)
  and records `decided_by` as the identity's performer, the nearest actor of a delegated call,
  as an audit row records its actor (`handlers.py:235`).
- **Evidence:** `test_proposal_kit.py`, `test_deciding_needs_a_principal`.
- **Class:** `spec-gap`.
- **Action:** decided.

## D-385 — Close-out: a model-backed proposer needs no factory

- **Touches:** row 6 (`LOCKED`); §5's `factories.py`.
- **Kind:** resolved.
- **Built:** the proposer is a plain callable. A model-backed one is the application's function
  calling `ctx.inference.model(spec).predict(...)`, and runs through the same kit, so §5's
  factory taking "an `InferenceSpec` **or** a plain callable" adds nothing a function does not
  already do, and is not built.
- **Evidence:** `test_proposal_kit.py`, `TestAModelBackedProposer`, after the deterministic
  legs, and `test_requesting_running_and_rejecting_write_nothing_downstream`, row 7's property.
- **Proposed row (RFC 0039):** `ASSUMED`. The proposer is a plain callable from the request to
  the draft, and a model-backed one is the application's function calling `ctx.inference`;
  there is no factory over an `InferenceSpec`. Supersedes §5's `factories.py` and §5.1's
  "or one built from an `InferenceSpec`".
- **Action:** decided.

## D-386 — `request` dispatches the run in its transaction, through an optional hook

- **Touches:** rows 15 and 16 (`ASSUMED`), as #958 amended them: the run is scheduled in the
  transaction that creates the proposal, and a pending proposal is reused only on the same
  scope and base.
- **Found:** the rows say where the run is scheduled, not who schedules it. The kit cannot
  enqueue on the application's run store itself, and an application that runs the proposer
  inline, as the tests do, schedules nothing.
- **Built:** `ProposalKit(dispatch=None)`. `request` resolves the base first, from the request
  or `base_of`, and looks for a pending proposal on that scope and base, a missing base
  matching only a missing one (`handlers.py:75`). Otherwise it creates one and calls
  `dispatch(ctx, created)` (`:91`), inside `request`'s transaction on `tx_route`
  (`kit.py:143`). A dispatch that raises rolls the new proposal back. Without the hook the
  caller schedules the run, and the docs page says what a crash after the commit costs.
- **Evidence:** `test_proposal_kit.py`, `test_a_request_against_a_newer_base_gets_a_new_proposal`,
  `test_a_new_proposal_dispatches_its_run_in_the_requests_transaction` and
  `test_a_dispatch_that_fails_leaves_no_pending_proposal`.
- **Class:** `spec-gap`.
- **Action:** decided.

## D-387 — The pending uniqueness is a filtered guarantee that the renderer does not print

- **Touches:** row 16 (`ASSUMED`), as #958 amended it: at most one proposal pending per scope
  and base, under concurrent requests.
- **Found:** two concurrent requests both found nothing pending and both created a proposal,
  each dispatching a run. The fix needs no new field: `UniqueTogether` takes a `where`, so the
  collection declares `UniqueTogether(("scope", "base"), where=status pending)`
  (`record.py:206`). Postgres and Mongo keep a filtered uniqueness
  (`unique_together_filtered`), and a store that cannot keep one refuses at wiring. RFC 0080's
  `document_shape` refuses a filtered uniqueness, since a plain unique index cannot keep it
  (`src/forze_postgres/kernel/catalog/owned/documents.py:383`). The collection is `KIT`, so
  nothing prints it anyway, and the application's migration adds the partial index, as the
  docs page shows.
- **Built:** the guarantee; the losing request's create fails as a `conflict`, and nothing
  it dispatched commits.
- **Evidence:** `test_proposal_kit.py`, `test_concurrent_requests_leave_one_proposal_pending`,
  red before the guarantee; `test_pg_proposal_kit.py`,
  `test_one_proposal_is_pending_per_scope_and_base`, which fails when the index is not unique.
- **Class:** `discovery`.
- **Action:** decided.

**Drift count: 0.** Unit 40 holds seven entries, D-381 to D-387: five `spec-gap`, one
`discovery` and one close-out.

# Unit 41 · RFC 0006 P6 — what the first JSON-mode consumer needs

Branch `feat/inference-p6-consumer-gaps`. §5.1's four items, with row 33 settled by the
maintainer as a meter scope (row 38).

- Row 7 (`LOCKED`) holds as row 38 narrows it: `predict` returns `Out` alone, and the span
  keeps the numbers.
- Rows 34–36 (`ASSUMED`) hold; D-388 to D-390 and D-392 fill in what they and row 38 leave
  open.
- Row 35's belief about DeepSeek is still unverified: nothing here calls its API.

**Drift count: 0.** Five entries, D-388 to D-392: four `spec-gap` and one close-out.

## D-388 — The meter is fed once per request, under the model the provider names

- **Touches:** row 38 (`LOCKED`): the meter sums per model what the calls reported.
- **Found:** the span is written once per port call, because an attribute is overwritten,
  while a meter sums, and the model that answered is a property of one response. Neither
  dialect told the adapter which model answered.
- **Built:** `WireProtocol.response_model(body)`, the response's top-level `model` on both
  generation dialects and `None` on the scoring ones (`protocols/generation.py:451`). The
  adapter reports each request to the open meters before decoding it, so a reply that fails
  to decode still counts, and under the route's own model name when the reply names none
  (`adapters/inference.py:141`). A dialect without the member reports under the route's
  name, the fallback `usage_attributes` already has. A reply naming its model but no usage
  is reported with its counts unknown; one naming neither, as a scoring reply, is not
  reported.
- **Evidence:** `tests/unit/test_forze_inference/test_generation_route_extras.py`,
  `test_two_calls_sum_to_what_their_spans_carry`,
  `test_the_model_is_the_one_the_provider_says_answered`,
  `test_a_reply_that_fails_to_decode_still_counts`,
  `test_a_reply_reporting_no_usage_still_names_its_model` and
  `test_a_scoring_route_adds_nothing`; all fail with the report removed.
- **Class:** `spec-gap`.
- **Action:** decided.

## D-389 — A closed scope stops counting; the scopes around it do not

- **Touches:** row 38 (`LOCKED`).
- **Found:** a task started inside a scope inherits it and can outlive it. Counting its
  calls would change a meter whose `latency_ms` has already stopped, after the caller stored
  what it read.
- **Built:** the scope freezes its counts and its time at exit. A report walks every open
  scope from the innermost out and skips the closed ones
  (`src/forze/application/contracts/inference/metering.py:187`), so an enclosing scope still
  counts the late task.
- **Evidence:** `tests/unit/test_forze/application/contracts/test_inference_metering.py`,
  `test_a_closed_scope_stops_counting_but_the_one_around_it_does_not`.
- **Class:** `spec-gap`.
- **Action:** decided.

## D-390 — `extra_body` is copied at wiring, and its key list is the encoder's

- **Touches:** row 34 (`ASSUMED`).
- **Found:** a frozen config holding the caller's own mapping sends whatever the caller
  changes it to later, past the refusal, and a nested value the encoder shares with each
  request body lets one request change the next. And a refused-key list kept apart from the
  encoder drifts when the encoder gains a key.
- **Built:** an attrs converter takes a copy through JSON, from any mapping, its own output
  included, so `attrs.evolve` works, and freezes it all the way down. It refuses a
  non-string key and a value JSON cannot carry (`protocols/generation.py:276`). Each request
  gets a fresh, writable copy (`:315`). Each dialect names
  every top-level key it writes beside its encoder (`openai_chat.py:62`,
  `anthropic_messages.py:64`), both cap names included on the chat dialect, so an extra
  cannot add a second cap. `stream` and `n` are refused on both dialects.
- **Evidence:** `test_generation_route_extras.py`,
  `test_the_extras_are_the_ones_wired_not_a_later_change`,
  `test_a_wired_route_can_be_copied_with_a_change`,
  `test_the_wired_extras_cannot_be_changed_in_place`,
  `test_a_body_changed_after_sending_leaves_the_next_one_alone` and
  `test_every_key_the_dialect_writes_is_one_it_refuses`, which fails when a key leaves the
  list.
- **Class:** `spec-gap`.
- **Action:** decided.

## D-391 — Close-out: P6 is done as §6 states it

- **Touches:** §6, P6's four items.
- **Built:** item 1, `test_it_sends_exactly_the_body_it_was_wired_for`; item 2, the two
  parametrized refusal tests; item 3, `test_two_calls_sum_to_what_their_spans_carry`; item 4,
  `test_the_lifecycle_step_builds_its_client_with_it`,
  `test_the_routed_client_builds_one_per_tenant` and
  `test_connection_retries_resend_what_never_arrived_and_nothing_else`. The last runs a
  refused port and a server answering 500 through `httpx.AsyncHTTPTransport(retries=1)`, and
  counts two connection attempts for the first and one request for the second.
- **Class:** close-out.
- **Action:** decided.

## D-392 — The client builds the transport, once, and closes one it could not use

- **Touches:** row 36 (`ASSUMED`): the transport factory is called once per client.
- **Found:** the startup hook called the factory before the client's guarded setup. A
  second startup built a transport the open client never used, and a client that could not
  be built, as for a base URL with no valid port, left its transport open. A transport also
  replaces httpx's own, and with it the proxy httpx reads from the environment.
- **Built:** `InferenceHttpClient.initialize(transport_factory=)`, called inside the guarded
  setup, and refused alongside `transport=` (`src/forze_inference/http/kernel/client.py:136`).
  A client that cannot be built closes the transport. The step and the routed client pass
  the factory through. The docstrings and the docs page say a factory names the egress
  proxy itself.
- **Evidence:** `test_generation_route_extras.py`,
  `test_a_second_startup_builds_no_second_transport` and
  `test_a_client_that_cannot_be_built_closes_its_transport`, both red before the change.
- **Class:** `spec-gap`.
- **Action:** decided.

# Unit 42 · RFC 0080 — what the 0.25.0 pre-release audit found in the startup check

Branch `fix/postgres-schema-check`. An audit of the owned-table comparison before 0.25.0,
each finding reproduced against Postgres 18 first.

- Row 14 (`ASSUMED`) is narrowed by row 49, the maintainer's answer to D-393.
- Rows 23 and 47 (`ASSUMED`) hold; D-394 fills in where the comparison read a table the
  store serves as one it cannot.
- Row 49 (`ASSUMED`) would refuse one more text type at startup if D-395's proposed row is
  accepted; D-396 carries D-394's optional-column rule to partitioned tables.

**Drift count: 2.** Four entries, D-393 to D-396: two `drift`, two `spec-gap`.

## D-393 — A smaller integer refuses startup

- **Touches:** row 14 (`ASSUMED`): startup refuses what makes the adapter's writes fail, and
  warns on a narrower column.
- **Found:** an `integer` where forze declares `bigint` passed startup, then every
  `PostgresHlcCheckpointStore.advance()` failed, since a packed HLC is
  `physical_ms << 16`. The error named a precondition, not the column.
- **Built:** the diff emits `narrower_integer` for a smaller integer, which
  `REFUSED_FINDINGS` refuses (`src/forze_postgres/execution/lifecycle/owned_schema.py`); a
  length-limited text column keeps `narrower`, which warns.
- **Evidence:** `test_pg_owned_schema_startup.py`, `test_a_smaller_integer_refuses_startup`,
  red before the change, and `test_a_length_limited_text_column_only_warns`.
- **Class:** `drift`.
- **Action:** the maintainer chose it, 2026-11-26; row 49.

## D-394 — Four shapes the store serves no longer refuse startup

- **Touches:** rows 14 and 47 (`ASSUMED`).
- **Found:** startup refused four tables the store serves:
  - a unique index whose columns sit in another order (`ON CONFLICT` infers by the set);
  - a primary key with `INCLUDE` columns, read as a key on them;
  - a `name` column, read as an array of `"char"`, since `name` has an element type;
  - a run table without the optional `coalesce_key`, whose required index went with it.
- **Built:** `satisfies` compares a unique index's keys as a set; the primary-key read stops
  at `indnkeyatts`; the column read tests `typcategory = 'A'`; an index over an optional
  column the table lacks is `index_missing`, which warns.
- **Evidence:** four tests in `test_pg_owned_schema_startup.py`, each red before the change.
- **Class:** `spec-gap`.
- **Action:** decided.

## D-395 — A `name` column refuses startup

- **Touches:** row 49 (`ASSUMED`): a length-limited text column only warns at startup, and
  row 23 counts `name` as one.
- **Found:** in review on #965. A `varchar(n)` refuses a long value with an error, but
  `name` cuts it to 63 bytes without one, so two inbox routes or keys sharing a prefix
  become one row. D-394 listed a `name` column among the tables the store serves; it is
  not one. On `main` startup refused it only because the column read took it for an array.
- **Built:** the diff emits `truncating` for a `name` column where forze declares text, and
  `REFUSED_FINDINGS` refuses it (`src/forze_postgres/kernel/catalog/owned/diff.py`,
  `_narrower_finding`). Every other length-limited text column keeps `narrower`.
- **Evidence:** `test_owned_schema_startup.py`, `test_a_name_column_is_refused`, red with
  `truncating` out of `REFUSED_FINDINGS`; `test_pg_owned_schema_startup.py`,
  `test_a_name_column_reads_as_narrower_text_and_refuses_startup`.
- **Class:** `drift`.
- **Proposed row (RFC 0080):** `ASSUMED` — the startup step also refuses a `name` column
  where forze declares text, since it truncates past 63 bytes without an error; narrows
  row 49.

## D-396 — An optional column's index waits on a partitioned table too

- **Touches:** row 14 (`ASSUMED`), and D-394's fourth shape.
- **Found:** in review on #965. D-394 graded a required index over a missing optional
  column as `index_missing` only on a plain table; a partitioned one still reported
  `required_index_missing`, which refuses startup.
- **Built:** both paths take the finding from one helper
  (`src/forze_postgres/kernel/catalog/owned/diff.py`, `_missing_index_finding`). It reads
  the columns each key and the predicate reference (`matching.py`, `key_columns`, a cast's
  type left out), so an expression key such as `lower(tag)`, or a predicate such as
  `tag IS NOT NULL`, waits on `tag` as a bare key does.
- **Evidence:** `test_owned_store_schema.py`,
  `test_a_log_missing_an_optional_column_and_its_index_starts`, red before the change on
  both table kinds.
- **Class:** `spec-gap`.
- **Action:** decided.


# Unit 43 · RFC 0086 P1–P3 — the authentication context, the re-check and TOTP

Branches `feat/authn-context-step-up` (P1), `feat/authn-reauthenticate` (P2) and
`feat/authn-totp-recovery-codes` (P3), built in parallel after #1003 merged. P1's refinements
were folded into the RFC during its review on #1003; what follows is what P2 and P3 found.
The maintainer accepted every proposed row on 2026-12-01; each is appended to RFC 0086 as
rows 44 to 52.

- Row 9 (`ASSUMED`) is departed from by D-397 and widened by D-398.
- Rows 10, 22, 23, 25, 34, 35, 37 and 41 (`ASSUMED`) are filled in by D-399 to D-405.
- Row 11 (`ASSUMED`) holds; D-405 records how its factor set grows by phase.

**Drift count: 1.** Ten entries, D-397 to D-406: one `drift`, nine `spec-gap`.

## D-397 — The per-principal lockout key leaves the login namespace

- **Touches:** row 9 (`ASSUMED`) and §5.3 step 1, which key the re-check lockout as
  `login_digest(f"principal:{id}")`; §5.7 keys WebAuthn the same way, as
  `login_digest("webauthn:" + rawId)`.
- **Found:** the password login counts failures under the login string as typed, including
  strings that name no account, by design, so unknown logins lock exactly like known ones.
  A key built with `login_digest` from a derived string therefore equals the key of a
  password login typed as that string: anyone who knows a principal's id could lock its
  re-checks and TOTP confirmations by failing logins as `principal:<id>`. P3's independent
  review found it, and P2 reached the same conclusion on its own.
- **Built:** `principal_digest(id)` = `sha256("lockout-principal:" + id)`, a key space of its
  own, used by the password re-check (P2) and TOTP confirmation (P3), and exported so later
  phases reuse it. P5 is building WebAuthn with a separately prefixed digest too.
- **Evidence:** P3's `test_password_logins_named_after_a_principal_do_not_lock_it`, red
  before the change with `login_locked`; P2's sabotage of the key prefix is caught.
- **Class:** `drift` — the RFC named the key, and building it as named would have been the
  defect.
- **Action:** accepted by the maintainer, 2026-12-01; row 44.

## D-398 — A password re-check also counts on the account's logins

- **Touches:** row 9 (`ASSUMED`): re-check failures count on a lockout key per principal.
- **Found:** with the per-principal key alone, a stolen session gets the re-check budget on
  top of the login's budget for guessing the same password: twice the guesses per window.
  #1004 closed the same gap for `change_password`, where the check now counts on every
  login the account accepts.
- **Built:** the password factor checks and records on the principal key and on
  `login_digest(username)` and `login_digest(email)` when the account is active; any locked
  key refuses, with `retry_at` the latest end; a success resets them all. A principal with no
  active password account keeps the principal key alone. The mock re-check port does the
  same over every login seeded for the principal.
- **Evidence:** eight tests red before the change (`DID NOT RAISE` on the shared-budget
  cases); ten mutations caught.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 45.

## D-399 — `forze_mock` gains a re-check port

- **Touches:** row 34 (`ASSUMED`): `forze_mock` gains only the context and `reissue_tokens`.
- **Found:** the mock-coverage gate requires every new dependency key to have a mock or a
  reasoned exemption, and without a mock re-check port a mock-backed app cannot register
  `reauthenticate` at all.
- **Built:** `MockReauthenticationPort`, registered by `MockDepsModule`. It runs without a
  lockout when the module configures none, and does not apply the acknowledgement refusal,
  as the mock's other ports do.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 46.

## D-400 — Four choices the re-check needed and the RFC left open

- **Touches:** rows 8, 9 and 35 (`ASSUMED`).
- **Found and built:**
  - `reauthentication_unavailable` is an `authorization` error (403), so a client that
    refreshes on every 401 does not loop on it;
  - a reissue that loses its revision-checked write to a concurrent refresh or revocation
    answers `session_revoked`;
  - a locked re-check also emits `LOGIN_LOCKED` with `stage="reauthenticate"`, as the
    password login does;
  - the request body is `{"password": ...}`, which P3 and P6 widen with optional fields
    without breaking a client.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 47.

## D-401 — `recheck_window` lives on `MfaPolicy`

- **Touches:** row 25 (`ASSUMED`) and §5.5, which put the re-check window for disabling TOTP
  and generating recovery codes on `TotpConfig`.
- **Found:** the kit attaches `RecentAuthRequired` to those operations, and `forze_kits`
  cannot import `forze_identity`, where `TotpConfig` lives.
- **Built:** `MfaPolicy(recheck_window=...)` on `AuthnSpec.mfa`, read by the kit.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 48.

## D-402 — The second-factor tables are opt-in for the inventory

- **Touches:** row 10 (`ASSUMED`): nothing new registers under the default policy.
- **Found:** a catalogued spec that no dependency binds fails assembly, so listing the three
  new specs in the default identity inventory would break every app on the default policy.
- **Built:** `SECOND_FACTOR_SPECS` and `spec_contributions(second_factors=True)`; the specs
  are not in `AUTHN_SPECS` or the default `identity_document_names()`.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 49.

## D-403 — A missing keyring refuses through the registry's requirement

- **Touches:** row 23 (`ASSUMED`): startup refuses TOTP without a keyring unless
  `acknowledge_plaintext=True`.
- **Found:** the registry already has a mechanism for a dependency that needs another one,
  with a refusal that names the remedy.
- **Built:** wiring TOTP declares the keyring as a requirement, so a missing one fails
  assembly with `dependency_requirement_unbound`, naming `acknowledge_plaintext`. The adapter
  itself raises `totp_keyring_missing` only when built directly without one. A second
  mechanism lost: two refusals for one omission would drift apart.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 50.

## D-404 — Seven TOTP details the RFC left open

- **Touches:** rows 22, 35, 37 and 41 (`ASSUMED`), and §5.5.
- **Found and built:**
  - a successful confirmation does not reset the principal lockout key, since one right code
    should not wipe a guessing run on another factor (row 41);
  - a code that matches two steps in the window spends the later one, or it would pass again
    at that step (row 22);
  - the purge is a module function, not a store method, so it needs no pepper (row 37);
  - P3 adds only `RECOVERY_CODE_USED`; the enrolment and generation events land with P4's
    others (row 35);
  - no `TotpVerifierDepKey`: one adapter implements both TOTP ports, and P2 and P4 build it
    inside `forze_identity`;
  - disabling or resetting with nothing enrolled answers 204, as a delete of nothing does;
  - the unnamed refusals are `totp_enrolment_invalid` (401: unknown, expired, used or
    another principal's enrolment), `totp_already_enrolled` (409), `totp_secret_unreadable`
    and `totp_lockout_missing`.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 51.

## D-405 — `SecondFactor` and `MfaPolicy` grow by phase

- **Touches:** rows 11 and 17 (`ASSUMED`), which describe the full policy.
- **Found:** each phase can only name what exists by then.
- **Built:** P3's `SecondFactor` is `totp` and `recovery_code`, and its `MfaPolicy` holds
  `factors` and `recheck_window`; P2's `reauthentication` flag joins it at merge. P4 adds
  `password` and the mode, P6 `webauthn`. Widening a literal and adding defaulted fields
  breaks nothing.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 52.


## D-406 — A right password leaves the shared principal count

- **Touches:** row 45 (`ASSUMED`, accepted 2026-12-01) and D-398, whose password re-check
  resets every key it counts on after a success, the principal key included; row 51's rule
  that a success on one factor does not clear another's guessing run; §9's "still bounded".
- **Found:** in review on #1008. TOTP re-checks count on the same principal key, so a holder
  of a session and the password could alternate a wrong code and a right password, and the
  count would start over each time: TOTP guessing without the principal lockout ever binding.
- **Built:** on the P2 branch (`feat/authn-reauthenticate`), a right password resets only the
  password's own login keys; the principal key, shared across factors, is never reset by a
  success and only expires with its window. The mock re-check port does the same.
- **Evidence:** `test_a_password_success_leaves_the_shared_principal_key` and, on both stacks,
  `test_a_right_recheck_keeps_the_principal_count`, red before the change; restoring the reset
  makes all three fail.
- **Class:** `spec-gap`.
- **Proposed row (RFC 0086):** `ASSUMED` — a success resets only the keys of the factor that
  passed; the principal key, shared across factors, is never reset by a success and expires
  with its window, so §9's bound holds. Narrows row 45.
- **Action:** proposed; awaiting the maintainer.


## Decision-row outcomes — 2026-12-01 (RFC 0086)

The maintainer accepted D-406 as proposed, now RFC 0086 §11 row 53. It narrows row 45, which
stands as written.

| RFC | Row | Outcome | Grade | Decision | From |
|---|---|---|---|---|---|
| 0086 | 53 | Accepted | `ASSUMED` | A success resets only the keys of the factor that passed; the principal key, shared across factors, is never reset by a success and expires with its window | D-406 |

---

# Unit 44 · RFC 0086 P5 — passkeys in the identity plane

Branch `feat/authn-webauthn`, cut from P3's branch. P5 in full: the WebAuthn contracts, the
`fido2` verifier and ceremonies over its parsers alone, the credential store and the software
authenticator; P6's operations and routes are not in it. The maintainer accepted every
proposed row on 2026-12-01; each is appended to RFC 0086 as rows 54 to 61.

- Rows 27, 31, 33, 34 and 38 (`ASSUMED`) hold.
- §5.7's lockout key is departed from by D-407, as row 44 foresaw.
- Rows 3, 28, 29, 30, 32 and 35 (`ASSUMED`) are filled in by D-408 to D-414.

**Drift count: 1.** Eight entries, D-407 to D-414: one `drift`, seven `spec-gap`.

## D-407 — The passkey lockout key keeps its own namespace and its case

- **Touches:** §5.7, which keys a passkey's lockout as `login_digest("webauthn:" + rawId)`,
  and row 44.
- **Found:** besides the collision row 44 records, `login_digest` lowercases its input, and
  base64url credential ids differ by case, so two credentials could share one key.
- **Built:** `sha256("lockout-webauthn:" + rawId)`, case kept.
- **Evidence:** the orchestrator sabotage that keys a passkey by the login digest is caught.
- **Class:** `drift`.
- **Action:** accepted by the maintainer, 2026-12-01; row 54.

## D-408 — The flags and the response shape are checked as registered

- **Touches:** rows 3 and 28 (`ASSUMED`) and the §5.7 check order.
- **Found and built:**
  - `hwk` or `swk` comes from the backup-eligible flag stored at registration; an assertion
    whose eligible flag differs from it is refused, and so is a backed-up flag without the
    eligible one (W3C WebAuthn Level 3 §7.2);
  - `crossOrigin: true` is refused as part of the origin step;
  - `id` must equal `rawId`, every binary field must be canonical unpadded base64url, and
    `rawId` is capped at 1,023 bytes on assertions as on registrations; the shape is read
    after the ceremony is consumed.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 55.

## D-409 — Three more relying-party settings refuse startup

- **Touches:** row 30 (`ASSUMED`) and the §5.7 config table.
- **Built:** `rp_id` must be a lowercase host name; an origin carrying its scheme's default
  port, or port 0, is refused, since a browser never sends one; a bare string as `origins` is
  refused rather than read as a sequence of characters.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 56.

## D-410 — Registration refusals are a 400, and labels are bounded

- **Touches:** §5.7, which names no kind for a failed registration.
- **Built:** `webauthn_registration_failed` is a `validation` error (400): a 401 would read as
  the session ending, which a failed registration says nothing about. Labels are capped at 256
  characters (`webauthn_label_invalid`).
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 57.

## D-411 — The counter rule runs again after a stale write

- **Touches:** row 29 (`ASSUMED`) and §5.7 step 10.
- **Found:** a login that loses the revision check on the counter write re-reads the row; the
  RFC did not say what the re-read decides.
- **Built:** the re-read applies the counter rule again, so a lower count is never written.
  The loser of a benign race can be refused and reported as a regression, the safe direction.
- **Evidence:** both race orders are tested; the sabotage that drops the re-read's rule is
  caught.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 58.

## D-412 — The adapters emit the factor events

- **Touches:** row 35 (`ASSUMED`).
- **Built:** `FACTOR_ENROLLED` and `FACTOR_REMOVED` are emitted by the passkey adapters, at
  registration finish and at revoke, so every caller gets them; P6's operations must not emit
  them a second time. TOTP does not emit them yet; it joins when P4 lands the other events.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 59.

## D-413 — Eligibility, re-registration and the unique id

- **Touches:** §5.7 and §6.
- **Built:**
  - a valid assertion from an ineligible principal gets the eligibility gate's own error, as a
    password does; with the deactivation cascade on (the default), a deactivated principal's
    passkeys are inactive and get the uniform error, which is what §6 asks for;
  - `excludeCredentials` lists only active passkeys, so a device whose passkey was revoked can
    register again;
  - the unique `credential_id` is declared in `required_indexes`, as P3's tables are:
    Postgres enforces it and checks it at startup, Mongo and the mock do not, and sequential
    duplicates are refused on every store by the pre-check.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 60.

## D-414 — Hint decoys assume an exact login lookup

- **Touches:** row 32 (`ASSUMED`).
- **Found:** decoys are keyed by the exact login string, as the RFC says. If an app's account
  lookup were case-insensitive, two spellings of one login would share the real ids but not
  the decoys, which singles the real ids out.
- **Built:** nothing changes in code: the shipped lookup is exact. The passkeys docs say that
  hints assume it.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 61.

# Unit 45 · RFC 0086 P4 — the multi-factor login

Branch `feat/authn-mfa-login`, cut from P3's branch. P4 in full for TOTP and recovery codes:
the ticket, `mfa_challenge` and `mfa_verify`, their routes, and the orchestrator's
`completes_login`; the passkey rules wait for P5 and P6. The maintainer accepted every
proposed row on 2026-12-01; each is appended to RFC 0086 as rows 62 to 70.

- §5.6's `mfa_verify` shape and sample body are departed from by D-417 and D-418.
- §5.6 steps 4, 7 and 9 are overridden by D-421, which a review of the RFC found.
- Rows 35, 42 and 43 (`ASSUMED`) are filled in or widened by D-419, D-420 and D-422.
- D-422 also adds the factor events that rows 51 and 59 left to P4.

**Drift count: 2.** Nine entries, D-415 to D-423: two `drift`, seven `spec-gap`.

## D-415 — The enrolment ticket confirms the TOTP enrolment it started

- **Touches:** §5.6's `mfa_challenge` and step 6.
- **Built:** `mfa_challenge` starts a TOTP enrolment for the ticket's principal, and its
  `enrolment_id` is that enrolment's own token. `MfaPort.verify` takes it as `enrolment_id=`,
  and `confirm_enrolment` confirms. A foreign, expired or missing enrolment fails like a wrong
  code. A wrong code counts on the ticket's key, and on the principal key through
  `confirm_enrolment`'s own lockout; a locked principal key answers `login_locked`.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 62.

## D-416 — `mfa_challenge` answers a TOTP enrolment only

- **Touches:** §5.6's `mfa_challenge`.
- **Built:** `challenge` returns a `TotpEnrolment`, and the operation reuses the TOTP
  enrolment body. The WebAuthn options join with P6.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 63.

## D-417 — The verify body names its factor by its field

- **Touches:** §5.6's `mfa_verify(ticket, factor, …)`.
- **Built:** the body takes `ticket` and exactly one of `totp_code` and `recovery_code`, plus
  `enrolment_id` on an enrolment ticket, as the reauthenticate body does, not a `factor` with a
  code. There is no `password` field, since no ticket lists `password` before P6.
- **Class:** `drift`.
- **Action:** accepted by the maintainer, 2026-12-01; row 64.

## D-418 — A pending login's body carries `access_token_type`

- **Touches:** §5.6's sample body.
- **Found:** the login response inherits `access_token_type`, which cannot be null, so
  `exclude_none` keeps it: a pending body shows `"access_token_type": "Bearer"` beside the four
  fields. There is no ticket `expires_at`.
- **Class:** `drift`.
- **Action:** accepted by the maintainer, 2026-12-01; row 65.

## D-419 — `factor_unavailable` is a 400

- **Touches:** row 42 (`ASSUMED`) and §5.6's refusal codes.
- **Built:** a `precondition` error, not `authorization`, which the non-disclosing posture
  could render as a 404 without its code. `mfa_ticket_invalid` and `invalid_credentials` are
  401, and `login_locked` 429.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 66.

## D-420 — An offered factor the route does not wire refuses construction

- **Touches:** row 43 (`ASSUMED`).
- **Found:** a policy offering `totp` or `recovery_code` on a route that wires neither would
  find no usable factor for anyone, and `optional` would let every login through on the
  password.
- **Built:** `MfaAdapter` raises `mfa_factor_unwired` when it is built; the module does not
  see specs, so it cannot refuse earlier.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 67.

## D-421 — Ticket failures count on the principal key, which no completion resets

- **Touches:** §5.6 steps 4, 7 and 9 and its lockout paragraph, and rows 45 and 53.
- **Found:** counting on the first factor's login key alone gave each login of an account its
  own budget, and a password re-check resets the login keys (row 45). A review of the RFC on
  #1014 raised the second; the first was found while building. With the principal key as the
  ticket's key, as for a first factor with no login string, a completed login reset the key
  row 53 says no success resets.
- **Built:** a ticket's failures count on its key and on the principal key, and both are
  checked before an attempt. A first factor with no login string keys its ticket by the
  principal key. A completed login resets the ticket's key only, and never the principal key,
  even when the two are one. A TOTP enrolment's confirmation counts on the principal key
  itself, so it adds only the ticket's key.
- **Evidence:** `test_failures_lock_the_principal_whichever_login_started_the_ticket` and
  `test_a_login_without_a_login_key_never_resets_the_principal_key`; the second fails with the
  reset restored.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 68.

## D-422 — The login's events, and the factor events P4 was to add

- **Touches:** row 35 (`ASSUMED`), and rows 51 and 59, which leave TOTP's enrolment and
  removal events and recovery-code generation's event to P4.
- **Built:**
  - a locked ticket key emits `LOGIN_LOCKED` with `details={"stage": "second_factor"}`, and
    `SECOND_FACTOR_REQUIRED` carries `factors` (comma-joined) and `enrol`;
  - TOTP's confirmation emits `FACTOR_ENROLLED` with `factor="totp"`, its disable and reset
    `FACTOR_REMOVED` with `revoked_by` (`owner` or `admin`), and recovery-code generation
    `RECOVERY_CODES_GENERATED` with `count`. A removal that finds nothing enrolled emits
    nothing. P4 adds the three kinds; P5 adds the first two as well, and whichever of P4 and
    P5 merges second keeps one definition.
- **Found:** the first build of P4 left these events out; a review of this log on #1014
  pointed at rows 51 and 59.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 69.

## D-423 — The passkey rules wait for P5 and P6

- **Touches:** §5.6's validation, the `mfa_factor_unavailable` backstop and `begin`.
- **Built:** none of them on this branch. The `required` validation with `webauthn` and
  `passkey_uv_satisfies_mfa=False` is subsumed, since `required` needs `totp` here.
  `passkey_uv_satisfies_mfa` exists and nothing reads it. `webauthn` as a factor, its ceremony
  in `mfa_challenge`, passkey enrolment and `password` after a passkey come with P6, and
  wiring the passkey login to `completes_login` falls to whichever of P4 and P5 merges second
  (row 40).
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 70.

## Decision-row outcomes — 2026-12-01 (RFC 0086 P2 to P5)

The maintainer accepted every row proposed by Units 43 to 45 as written. Rows 44 to 52 came
with Unit 43, rows 54 to 61 with Unit 44 and rows 62 to 70 with Unit 45; row 53 has its own
table above.

| RFC | Row | Outcome | Grade | Decision | From |
|---|---|---|---|---|---|
| 0086 | 44 | Accepted | `ASSUMED` | The per-principal lockout key is `principal_digest(id)`, a key space apart from the login's | D-397 |
| 0086 | 45 | Accepted | `ASSUMED` | A password re-check also counts on the account's logins | D-398 |
| 0086 | 46 | Accepted | `ASSUMED` | `forze_mock` gains a re-check port | D-399 |
| 0086 | 47 | Accepted | `ASSUMED` | `reauthentication_unavailable` is a 403, a reissue that loses its revision check answers `session_revoked`, and a locked re-check emits `LOGIN_LOCKED` | D-400 |
| 0086 | 48 | Accepted | `ASSUMED` | `recheck_window` lives on `MfaPolicy` | D-401 |
| 0086 | 49 | Accepted | `ASSUMED` | The second-factor specs are opt-in for the inventory | D-402 |
| 0086 | 50 | Accepted | `ASSUMED` | A missing keyring refuses through the registry's requirement | D-403 |
| 0086 | 51 | Accepted | `ASSUMED` | TOTP details: replay, the purge, the events P3 adds and the refusal codes | D-404 |
| 0086 | 52 | Accepted | `ASSUMED` | `SecondFactor` and `MfaPolicy` grow by phase | D-405 |
| 0086 | 54 | Accepted | `ASSUMED` | A passkey's lockout key is `sha256("lockout-webauthn:" + rawId)` | D-407 |
| 0086 | 55 | Accepted | `ASSUMED` | Flags and response shape are checked as registered | D-408 |
| 0086 | 56 | Accepted | `ASSUMED` | Startup also refuses three more relying-party settings | D-409 |
| 0086 | 57 | Accepted | `ASSUMED` | `webauthn_registration_failed` is a 400, and labels are bounded | D-410 |
| 0086 | 58 | Accepted | `ASSUMED` | After a stale counter write the re-read applies the counter rule again | D-411 |
| 0086 | 59 | Accepted | `ASSUMED` | The passkey adapters emit `FACTOR_ENROLLED` and `FACTOR_REMOVED` | D-412 |
| 0086 | 60 | Accepted | `ASSUMED` | Eligibility, re-registration and where the unique credential id is enforced | D-413 |
| 0086 | 61 | Accepted | `ASSUMED` | Hint decoys assume an exact login lookup | D-414 |
| 0086 | 62 | Accepted | `ASSUMED` | An enrolment ticket's `enrolment_id` is the TOTP enrolment's own token | D-415 |
| 0086 | 63 | Accepted | `ASSUMED` | Before P6, `mfa_challenge` answers a TOTP enrolment only | D-416 |
| 0086 | 64 | Accepted | `ASSUMED` | The verify body names its factor by its field | D-417 |
| 0086 | 65 | Accepted | `ASSUMED` | A pending login's body also carries `access_token_type` | D-418 |
| 0086 | 66 | Accepted | `ASSUMED` | `factor_unavailable` is a 400 | D-419 |
| 0086 | 67 | Accepted | `ASSUMED` | An offered factor the route does not wire refuses construction | D-420 |
| 0086 | 68 | Accepted | `ASSUMED` | A ticket's failures count on the principal key too, and no completed login resets it | D-421 |
| 0086 | 69 | Accepted | `ASSUMED` | The login's events, and the factor events P4 was to add | D-422 |
| 0086 | 70 | Accepted | `ASSUMED` | P4 ships no passkey rule | D-423 |

---

# Unit 46 · RFC 0086 P5 — the passkey review rounds and the merge after P4

Branch `feat/authn-webauthn`, PR #1016, after three review rounds and a merge of `main` with
P4 (#1015) in it. The maintainer accepted the four proposed rows on 2026-12-01; each is
appended to RFC 0086 as rows 71 to 74.

- Rows 3 and 55 (`hwk` and `swk` by the backup-eligible flag), 60 (where the unique
  credential id is enforced) and §5.7's non-discoverable passkeys with hints off held under
  review as written.
- Row 40 holds: merged second, P5 keeps one `FACTOR_ENROLLED` and `FACTOR_REMOVED` for both
  factor kinds, and the passkey path honours `completes_login`, so under a mode other than
  `off` a passed passkey neither resets its lockout key nor emits `LOGIN_SUCCEEDED`. The
  UV-passkey shortcut in `begin` and the passkey login operation stay with P6 (row 70).

**Drift count: 0.** Four entries, D-424 to D-427: two `discovery`, two `spec-gap`.

## D-424 — The user handle is kept from the first passkey, else keyed

- **Touches:** row 33, §5.7's "The user handle is 32 random bytes per principal".
- **Found:** two ceremonies begun before the first passkey, an enrolment after revoking every
  passkey, or one after a pepper rotation minted a second random handle, so a revoked
  credential left on the authenticator sat beside the new one as a second account.
- **Built:** a registration reuses the handle of the principal's first passkey, revoked or
  not; a principal with none gets an HMAC of the relying party id and the principal id under
  the challenge pepper. A rotation strands every ceremony in flight, since one pepper finds
  them, but before the first passkey it changes the keyed handle, so a registration abandoned
  on the authenticator can stay beside the next.
- **Evidence:** the tests for racing ceremonies, a revocation and a rotation each fail when the
  handle is drawn at random or read from active passkeys only.
- **Class:** `discovery`.
- **Action:** accepted by the maintainer, 2026-12-01; row 71.

## D-425 — A response is held to its ceremony more strictly

- **Touches:** §5.7's assertion steps 3, 4 and 7, and its registration checks.
- **Found:** a padded spelling of the challenge decoded to the issued bytes; a `topOrigin`
  passed beside `crossOrigin: false`; a hinted ceremony accepted a credential its options never
  listed; an integer `authData` made the attestation parser allocate that many bytes; a public
  key no signature could be checked with was stored.
- **Built:** the challenge compared as issued, non-ASCII refused; `topOrigin` refused; the
  listed ids stored on a hinted ceremony and enforced; byte-string `authData` required before
  parsing; the key built before it is stored.
- **Evidence:** each check's sabotage is caught.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 72.

## D-426 — Startup refuses mistyped passkey settings and missing passkey documents

- **Touches:** rows 30 and 56, §5.7's configuration table.
- **Found:** a float count or length, an integer duration, `127.1` and a percent-escaped
  origin host all passed construction and failed later, or never matched a browser; wiring
  without the passkey documents passed the boot.
- **Built:** each is refused at construction, and the passkey factories declare their
  document ports.
- **Evidence:** each refusal's sabotage is caught.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-01; row 73.

## D-427 — Passkey lists read every page, and the cap can be overrun

- **Touches:** §5.7's "the principal must be under `max_credentials`" and the lifecycle list.
- **Found:** a list refused past 200 rows, which revoked passkeys reach; offset pages skipped a
  passkey revoked between them; simultaneous registrations pass the count together.
- **Built:** keyset pages by id with no cap; a hinted login lists only the oldest
  `max_credentials` real ids. The overrun is documented; atomic enforcement waits for a
  per-principal lock, which identity does not have.
- **Evidence:** the multi-page listing runs on the mock, Postgres and Mongo; offset paging's
  sabotage is caught.
- **Class:** `discovery`.
- **Action:** accepted by the maintainer, 2026-12-01; row 74.

## Decision-row outcomes — 2026-12-01 (RFC 0086 P5 review)

The maintainer accepted every row proposed by Unit 46 as written.

| RFC | Row | Outcome | Grade | Decision | From |
|---|---|---|---|---|---|
| 0086 | 71 | Accepted | `ASSUMED` | The user handle is the first passkey's, else keyed from the relying party and the principal | D-424 |
| 0086 | 72 | Accepted | `ASSUMED` | A response is held to its ceremony more strictly | D-425 |
| 0086 | 73 | Accepted | `ASSUMED` | Startup refuses mistyped passkey settings and missing passkey documents | D-426 |
| 0086 | 74 | Accepted | `ASSUMED` | Passkey lists read every page, and the cap can be overrun | D-427 |

---

# Unit 47 · RFC 0086 P6 — passkeys through the kit and the multi-factor login

Branch `feat/authn-passkey-ops`, PR #1018. The maintainer accepted the six proposed rows on
2026-12-02, after the first review round; each is appended to RFC 0086 as rows 75 to 80.

- §5.8's `mfa` from a passkey that verified its user held as written: it is recorded at login
  and on a re-check even with `passkey_uv_satisfies_mfa=False`, which only stops a passkey
  from completing a login alone.
- Two verifications racing on one enrolment ticket, each with its own registration, can both
  store a passkey while only one gets tokens; row 74's per-principal lock would close it.

**Drift count: 0.** Six entries, D-428 to D-433: one `discovery`, five `spec-gap`.

## D-428 — A passkey login's ticket counts on the passkey's key

- **Touches:** row 68's "a first factor with no login string keys its ticket by the principal
  key", §5.6's ticket for a passkey first factor; row 54.
- **Built:** `webauthn_login_finish` hands `mfa.begin` the passkey's own lockout key, as
  `password_login` hands it the login's. Second-factor failures then lock that passkey's login,
  and the step completing the login resets it, as under `off`.
- **Evidence:** handing the ticket the principal key instead is caught.
- **Class:** `spec-gap`: §5.6 predates row 54's key for passkeys.
- **Action:** accepted by the maintainer, 2026-12-02; row 75.

## D-429 — Registering and revoking a passkey need a recent factor check

- **Touches:** §5.8's table, which guards the passkey registration and revocation with
  `AuthnRequired` alone.
- **Found:** a passkey logs in alone, so a stolen session registering its own keeps the account
  past every session revocation. In review, a registration begun just inside the window could
  still store its passkey after the window lapsed.
- **Built:** `webauthn_register_begin`, `webauthn_register_finish` and
  `revoke_webauthn_credential` also run `RecentAuthRequired(max_age=recheck_window)` as each
  starts, so the window can end only during a finish's own run.
- **Evidence:** removing the check from any of the three is caught.
- **Class:** `discovery`.
- **Action:** accepted by the maintainer, 2026-12-02; row 76.

## D-430 — A passkey check after a first factor is bound to what began it

- **Touches:** §5.6's "a passkey assertion against a ceremony bound to this ticket", §5.8's
  "a `webauthn_assertion` ceremony bound to the principal".
- **Built:** the ceremony stores the principal's active credential ids and a binding,
  `mfa:<ticket row id>` or `reauthenticate:<session id>`, and is consumed before the binding is
  compared. A principal with no active passkey gets `factor_unavailable`; a re-check begun
  without a session is refused. A registration begun for an enrolment ticket carries the
  ticket's binding, and one begun on the self-service route carries none.
- **Evidence:** the bound-check scenario runs on the mock, Postgres and Mongo; dropping the
  binding, or letting a registration complete an ordinary ticket, is caught.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-02; row 77.

## D-431 — A password after a passkey counts on the account's login keys

- **Touches:** §5.6's lockout paragraph; row 45.
- **Built:** a locked `login_digest` of the account's username or email refuses a password on
  a ticket before it is checked, a wrong one counts on them, and the completing step resets
  them, as a re-check does.
- **Evidence:** dropping the login keys is caught, and a locked login refuses even the right
  password.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-02; row 78.

## D-432 — The shapes of passkeys in the multi-factor login

- **Touches:** rows 63 and 64; row 43's `mfa_factor_unavailable`.
- **Built:** `AuthnMfaChallengeDTO` on a route offering `webauthn`, `AuthnTotpEnrolmentDTO`
  elsewhere; `password`, `ceremony_id` and `credential` on `mfa_verify`, the last two on
  `reauthenticate`; an `attestationObject` marks a registration, and the ticket decides which
  kind it accepts. In review, a blank secret on `reauthenticate` became malformed as on
  `mfa_verify`, and the rename's `label` became required, so an omitted one changes nothing.
  `mfa_factor_unavailable` is a `precondition` (400).
- **Evidence:** the route tests pin each body; the blank and label sabotages are caught.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-02; row 79.

## D-433 — P6 is breaking for port implementers

- **Touches:** §5.10's P6 row, which names only the new routes.
- **Built:** `ReauthenticationPort` gains `begin_reauthentication`, `FactorCredentials` gains
  `WebAuthnAssertionCredentials`, and `MfaPort.challenge` and `verify` widen to passkey
  ceremonies and registrations. The changelog carries the **Breaking** note.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-02; row 80.

## Decision-row outcomes — 2026-12-02 (RFC 0086 P6)

The maintainer accepted every row proposed by Unit 47; rows 76, 77 and 79 carry what the first
review round added.

| RFC | Row | Outcome | Grade | Decision | From |
|---|---|---|---|---|---|
| 0086 | 75 | Accepted | `ASSUMED` | A passkey login's ticket counts on the passkey's key | D-428 |
| 0086 | 76 | Accepted | `ASSUMED` | Registering and revoking a passkey need a recent factor check | D-429 |
| 0086 | 77 | Accepted | `ASSUMED` | A passkey check after a first factor is bound to what began it | D-430 |
| 0086 | 78 | Accepted | `ASSUMED` | A password after a passkey counts on the account's login keys | D-431 |
| 0086 | 79 | Accepted | `ASSUMED` | The shapes of passkeys in the multi-factor login | D-432 |
| 0086 | 80 | Accepted | `ASSUMED` | P6 is breaking for port implementers | D-433 |

---

# Unit 48 · RFC 0087 P1 — the series contract and the SQLite store

Branch `feat/sealed-series`. This unit covers all of RFC 0087 P1:

- the contract and `ctx.series`;
- the shared engine;
- `DDSketch.to_bins` and `from_bins`;
- the mock rows and `forze_sqlite`;
- the conformance battery on both, run sealed and unsealed;
- the docs page and the recipe.

Rows 11, 19 and 20 are settled as leaned.

**Drift count: 0.** Eight entries, D-434 to D-441: one `discovery`, seven `spec-gap`.

## D-434 — `reencrypt` returns its own report

- **Touches:** row 12's "returning `ReencryptReport`"; §5.8.
- **Built:** `SeriesAdminPort.reencrypt` returns `SeriesReencryptReport`. It carries
  `rewritten`, `skipped_missing` and `quarantined`, and lives in the contract layer.
- **Because:** `ReencryptReport` lives in `forze.application.integrations.crypto`, and the
  import-linter layers forbid a contract from importing an integration. It also has no field
  for the rows `reencrypt` moves into the quarantine.
- **Class:** `spec-gap`.
- **Proposed row (`ASSUMED`):** `reencrypt` returns `SeriesReencryptReport`, which adds
  `quarantined` to `ReencryptReport`'s two counts. It overrides row 12's return type only.

## D-435 — No transaction spans a compaction step

- **Touches:** §5.5's "runs the compaction step in a transaction of its own"; §5.9's
  transactions bullet.
- **Built:**
  - Each row operation of a store is one transaction. Most are one statement; a quarantine's
    move reads, inserts and deletes, and a drop deletes rows and their quarantined
    counterparts, each in one transaction.
  - `append` commits its raw row before its compaction step starts.
  - A rollup's insert ignores a duplicate, and a drop is bounded by the next tier's watermark.
    So a step cut short is redone by the next call.
  - An in-process lock per store serializes appends and compactions. Without it, a round could
    land in a bucket being rolled up.
- **Because:** the engine opens and seals rows through the async keyring between its reads
  and its writes. A SQLite transaction held across those awaits on the one shared connection
  would take in every other caller's statements.
- **Evidence:** the battery's bounded catch-up check and its retention check.
- **Class:** `discovery`: the keyring's awaits between the statements only showed up once the
  code existed.
- **Proposed row (`ASSUMED`):** each row operation is its own transaction. Compaction steps
  are idempotent and serialized in process, so none spans a transaction.

## D-436 — Which failures set a store aside, or move a row into the quarantine

- **Touches:** §5.7's "a store whose canary fails authentication", §5.5's "a finer row that
  does not open", row 14.
- **Built:**
  - A canary or row does not open when opening it raises `validation` (tampered, misplaced,
    malformed, or sealed under another key) or `not_found` (an unknown master key).
  - Any other failure propagates and moves nothing: `core.crypto.locked`, an unreachable key
    backend, or SQLite's `OperationalError`, such as a locked file.
  - Only damage reported by `PRAGMA quick_check`, or a file that is not a database, counts
    against the file itself.
- **Because:** an outage raising `infrastructure` must not set a sound store aside.
- **Evidence:** the battery's locked-keys check refuses with `core.crypto.locked` on an empty
  store and on a used one, and sets the used one aside only once other keys unlock it. The
  SQLite tests cover a garbage file and a store sealed under a recreated key.
- **Class:** `spec-gap`.
- **Proposed row (`ASSUMED`):** a store is set aside, and a row quarantined, only when opening
  it raises `validation` or `not_found`, or when SQLite reports the file damaged or not a
  database. Every other failure propagates.

## D-437 — The caps, the quarantine's lifetime and a tier's coverage, as leaned

- **Touches:** rows 11, 19 and 20.
- **Built:**
  - **Caps:** at most 10,000 points per round, keys of at most 256 characters, and a default
    `max_steps` of 5,000.
  - **Quarantine:** a quarantined row is deleted with its tier's rows past `keep`.
  - **`step_unserved`:** a tier's coverage starts at its oldest row.
  - **Error codes:** a bad round, or a naive append time, raises
    `core.series.points_invalid`. A naive or unaligned bound, a bad step or too many steps
    raises `core.series.range_invalid`.
- **Class:** `spec-gap`. These are the OPEN rows, settled as their leans said.
- **Proposed rows:** rows 11, 19 and 20 become `ASSUMED` as leaned.

## D-438 — Only a lost master key counts as `not_found`; the proposal in D-436 narrows

- **Touches:** D-436's proposed row; §5.7; row 14.
- **Built:** a row or canary does not open when opening it raises `validation`, or
  `not_found` with the code `core.crypto.master_key_unknown`. Any other `not_found` propagates
  and moves nothing.
- **Because:** found in review. The KMS port documents `not_found` for an unreachable or
  unresolvable key too, and a cloud backend outage must not set a sound store aside.
- **Evidence:** a keyring stub answering `not_found` with another code leaves the store, and
  its canary, untouched. Widening the classification back is caught.
- **Class:** `spec-gap`.
- **Proposed row (`ASSUMED`):** it supersedes D-436's proposal. A store is set aside, and a row
  quarantined, only on `validation`, the local KMS's `core.crypto.master_key_unknown`, or SQLite
  reporting the file damaged or not a database.

## D-439 — The `required_reach` floor refuses only an unsealed series

- **Touches:** row 2's "it is checked against `validate_required_reach`".
- **Built:** with a floor wired, an `encryption="none"` series is refused
  (`core.series.reach_floor`). A sealed series meets any floor.
- **Because:** found in review. The floor is the messaging reach ladder. Applied as written,
  an `end_to_end` floor, meant for brokers, would refuse every series, which has no consumer
  past its store and so no `end_to_end` level.
- **Class:** `spec-gap`.
- **Proposed row (`ASSUMED`):** a series meets any `required_reach` floor by sealing at rest,
  and only an unsealed series falls below one.

## D-440 — A row already in the quarantine is counted, by rollups and by reads

- **Touches:** §5.5's "a row that `reencrypt` moves aside leaves no `missing` count", row 25.
- **Built:**
  - The row store lists a tier's quarantined seconds in a range (`quarantined`).
  - A rollup adds the finer tier's quarantined rows in its bucket to `missing`.
  - A read adds the quarantined rows of the tiers it reads to each step's `Bucket.missing`.
  - Compaction writes its own losses into the rollup before it quarantines those rows, so none
    is counted twice.
  - A bucket holding only quarantined rows still rolls up. `reencrypt` opens and decodes every
    row, sealed or not, and moves any that fails aside, so it sweeps the rows compaction has
    passed, such as one whose move failed after its rollup was stored.
- **Because:** found in review. A row `reencrypt` moved aside before its bucket rolled up would
  otherwise leave that bucket reading as complete, and so would a rollup insert that failed
  after its rows had moved.
- **Evidence:** a battery check reads a step from raw rows and then from its rollup, and gets
  `missing == 1` both times. Dropping either count is caught.
- **Class:** `spec-gap`.
- **Proposed row (`ASSUMED`):** quarantined rows count toward `missing` wherever their step is
  read or rolled up, once. This overrides §5.5's sentence on rows `reencrypt` moves aside.

## D-441 — `relative_accuracy` is at least 0.01

- **Touches:** §5.2's "`relative_accuracy` outside `(0, 1)`" refusal; row 6.
- **Built:** `SeriesSpec` refuses `relative_accuracy` below 0.01, with `configuration`.
  `DDSketch` itself refuses only an accuracy whose `gamma` rounds to 1.
- **Because:** found in review. A sketch's 2,048 buckets span about `gamma ** 2048`. That is
  10^17 at 0.01, but only about 60 times at 0.001, so realistic values would collapse the low
  quantiles past the bound the spec promises. The sketch's own default is 0.01.
- **Class:** `spec-gap`.
- **Proposed row (`ASSUMED`):** `relative_accuracy` lies in `[0.01, 1)`.

## Decision-row outcomes — 2026-12-02 (RFC 0087 P1)

The maintainer accepted every row proposed by Unit 48. D-436's proposal was narrowed by D-438
before acceptance, and the two became one row.

| RFC | Row | Outcome | Grade | Decision | From |
|---|---|---|---|---|---|
| 0087 | 27 | Accepted | `ASSUMED` | `reencrypt` returns `SeriesReencryptReport` | D-434 |
| 0087 | 28 | Accepted | `ASSUMED` | No transaction spans a compaction step | D-435 |
| 0087 | 29 | Accepted | `ASSUMED` | Which failures set a store aside or quarantine a row | D-436, D-438 |
| 0087 | 30 | Accepted | `ASSUMED` | The caps, the quarantine's lifetime and a tier's coverage, as leaned | D-437 |
| 0087 | 31 | Accepted | `ASSUMED` | The `required_reach` floor refuses only an unsealed series | D-439 |
| 0087 | 32 | Accepted | `ASSUMED` | Quarantined rows count toward `missing` once; `reencrypt` sweeps | D-440 |
| 0087 | 33 | Accepted | `ASSUMED` | `relative_accuracy` is at least 0.01 | D-441 |

---

# Unit 49 · RFC 0086 follow-up — the principal lock (#1025)

Branch `fix/authn-principal-serialization`, PR #1025, merged 2026-12-02. It fulfils row 74's
deferred atomic enforcement and closes the enrolment-ticket race left open by Unit 47. The
maintainer accepted the three proposed rows on 2026-12-02; they are appended to RFC 0086 as
rows 81 to 83.

**Drift count: 0.** Three entries, D-442 to D-444: one `discovery`, two `spec-gap`.

## D-442 — Creating a credential locks its principal's row

- **Touches:** row 74's "atomic enforcement waits for a per-principal lock".
- **Built:**
  - A passkey registration, and an API-key issue or rotation, read the principal's policy row
    with `require_authentication_allowed(..., for_update=True)` before they write.
  - A deactivation takes that row right after the password account, and before the API keys,
    TOTP and passkeys.
  - A session issue takes it before its caller's API key, to match.
  - The kit runs `webauthn_register_finish` and `issue_api_key` in a transaction on
    `tx_route`, so the lock lasts until the credential commits.
- **Limits:**
  - It serializes on Postgres at read committed, the default. Above that, the count reads the
    snapshot taken before the lock's wait.
  - Mongo and the mock store lock nothing, and neither do `eligibility="allow_all"`,
    `tx_route=None` or a custom gate that ignores `for_update`.
  - A passkey registered while enrolling in the multi-factor login is stored by `mfa_verify`
    before its transaction opens, so its lock lasts only its own statement.
- **Evidence:** `test_pg_principal_serialization.py`, 13 tests: two registrations stopping at
  the cap, and a passkey, an API-key issue or a rotation racing a deactivation, both ways
  round. Each fails without the change, except a rotation the deactivation waits for.
- **Class:** `discovery`: the per-principal lock row 74 waited for already existed, as the row
  a session issue locks.
- **Action:** accepted by the maintainer, 2026-12-02; row 81.

## D-443 — An enrolment ticket is spent right before its passkey is stored

- **Touches:** the race Unit 47 left open: two verifications on one enrolment ticket, each
  with its own registration, could both store a passkey.
- **Built:** the verification spends the ticket right before it stores the passkey. The spend
  is revision-checked, so the one that loses stores nothing, on every store. If the store
  fails after that, the ticket stays spent.
- **Evidence:** `test_one_enrolment_ticket_verified_twice_at_once_stores_one_passkey` in the
  passkey conformance battery fails on the mock, Postgres and Mongo without the change.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-02; row 82.

## D-444 — The kit checks a standalone passkey registration inside its transaction

- **Touches:** row 28's "each ceremony is consumed before verification", for
  `webauthn_register_finish`.
- **Built:** that route checks the response inside the kit's transaction, so a refused
  registration rolls back the ceremony's consumption, and the ceremony stays usable until it
  expires. With `tx_route=None` there is no transaction, and a refused registration spends its
  ceremony.
- **Limits:** a registration while enrolling in the multi-factor login is checked by
  `mfa_verify` before its transaction opens, as every factor is, so a refused one spends its
  ceremony.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-02; row 83.

## Decision-row outcomes — 2026-12-02 (RFC 0086 follow-up, #1025)

| RFC | Row | Outcome | Grade | Decision | From |
|---|---|---|---|---|---|
| 0086 | 81 | Accepted | `ASSUMED` | Creating a credential locks its principal's row | D-442 |
| 0086 | 82 | Accepted | `ASSUMED` | An enrolment ticket is spent right before its passkey is stored | D-443 |
| 0086 | 83 | Accepted | `ASSUMED` | The kit checks a standalone passkey registration inside its transaction | D-444 |

---

# Unit 50 · RFC 0086 follow-up — a passkey enrolled at login in a transaction (#1031)

Branch `fix/authn-mfa-enrolment-tx`, PR #1031. Rows 81 and 83, as #1025 left them, hold only on
`webauthn_register_finish`; this unit extends them to a registration at `mfa_verify`. The
maintainer accepted the proposed row on 2026-12-03; it is appended to RFC 0086 as row 84.

**Drift count: 0.** One entry, D-445: one `discovery`.

## D-445 — A passkey enrolled at login registers in the kit's transaction

- **Touches:** rows 81 and 83, narrowed to `webauthn_register_finish`, and row 82's "if the
  store then fails, the ticket stays spent".
- **Built:**
  - `MfaPort.verify` takes `registration_tx`, the scope a passkey registration on an enrolment
    ticket runs in, and `AuthnMfaVerify` passes its `tx_route` transaction.
  - The ceremony's consumption, the checks, the principal's row lock, the ticket's spend and
    the insert commit or roll back together.
  - The ticket's attempt is claimed before the scope opens, and a failure is counted after it
    closes, so neither rolls back.
- **Limits:** with `tx_route=None` a refused registration spends its ceremony, and a store
  failing after the spend leaves the ticket spent, as before.
- **Evidence:**
  - `run_refused_enrolment_registration_scenario` in the passkey conformance battery, on the
    mock and Postgres: refused inside the transaction, the ceremony stays usable and the right
    answer to it completes the login; without one, the refusal spends it.
  - `test_a_deactivation_waits_for_a_passkey_enrolled_at_login` in
    `test_pg_principal_serialization.py`.
  - `test_a_passkey_enrolled_at_login_is_checked_and_stored_inside_a_transaction` in the kit's
    passkey tests.
  - Each fails with the scope removed from the adapter.
- **Class:** `discovery`: found reviewing rows 81 and 83, which first claimed the transaction
  for every registration the kit runs.
- **Proposed row (`ASSUMED`):** a passkey enrolled at login registers in the kit's transaction
  too. `MfaPort.verify` takes `registration_tx`, which the kit sets to its `tx_route`
  transaction. The ceremony's consumption, the principal's row lock, the ticket's spend and the
  passkey commit or roll back together, and the ticket's attempt and a failure are counted
  outside it. So rows 81 and 83 hold at `mfa_verify` as on `webauthn_register_finish`, and
  there a store failing after the spend leaves the ticket live; row 82's spent ticket remains
  only under `tx_route=None`. It widens rows 81 and 83 and narrows row 82.
- **Action:** accepted by the maintainer, 2026-12-03; row 84.

## Decision-row outcomes — 2026-12-03 (RFC 0086 follow-up, #1031)

| RFC | Row | Outcome | Grade | Decision | From |
|---|---|---|---|---|---|
| 0086 | 84 | Accepted | `ASSUMED` | A passkey enrolled at login registers in the kit's transaction too | D-445 |

---

# Unit 51 · RFC 0089 P1 — embeddings over any `/v1/embeddings` server (#1046)

Branch `feat/http-embeddings`, PR #1046. §5.1 in full: the provider, its module, docs and tests.
Row 15, the provider's own client key, was found while building and was appended to the RFC in
its own PR (#1035) before that merged, so it has no entry here.

**Drift count: 0.** One entry, D-446: one `discovery`.

## D-446 — No served model runs in CI; the provider is tested over a fake transport

- **Touches:** row 13 (`OPEN`), "the integration test server for each provider (TEI, Ollama,
  vLLM), settled by what runs a small model reliably in CI", and §6's container test.
- **Built:** no container test. The provider's 32 unit tests run over a fake transport that
  answers in the `/v1/embeddings` wire shape: body and index order, grouping, prefixes and
  per-kind fields, metering, eight reply refusals and the config refusals.
- **Evidence:** TEI and Ollama, run from their published images as the RFC's test would, download
  model weights from the hub when they start, so a CI job that depends on them fails whenever
  that download does. Serving a model from a local directory avoids the download, but needs its
  weights baked into an image or cached in CI, which this unit did not set up.
- **Class:** `discovery`: what runs reliably in CI could only be learned by trying.
- **Proposed row:** `ASSUMED` — **No served embeddings model runs in CI, for now**: the provider
  is tested over a fake transport speaking the wire shape, because the published server images
  download their weights at start. A model served from weights baked into an image or cached in
  CI would lift this. Supersedes row 13. Awaiting the maintainer.

---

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

# Unit 53 · RFC 0088 P1 — row-level security on Postgres document routes (#1047)

Branch `feat/postgres-rls`, PR #1047. §5.1–§5.8 for Postgres documents. Rows 6, 9 and 14 were
`OPEN` and are settled here; row 13 is `LOCKED` and its wiring-report mark could not be built,
which was surfaced in the PR. The maintainer accepted D-448 to D-452 on 2026-12-03; they are
appended to RFC 0088 as rows 18 to 22. D-453 and D-454 came from review rounds and are proposals.

**Drift count: 0.** Seven entries, D-448 to D-454: three `discovery`, three `spec-gap`, and one
decision on an `OPEN` row with a measurement behind it, classed `discovery`.

## D-448 — A missing session value is `authentication`

- **Touches:** row 6 (`OPEN`).
- **Built:** a value that cannot be resolved refuses with `authentication`, code
  `postgres_session_value_missing`, before any statement. The caller fixes it by authenticating
  or binding a tenant; a wiring fault is caught at construction instead.
- **Evidence:** `test_a_missing_value_is_refused_before_any_statement` (integration) and
  `test_a_missing_value_is_refused_by_name` (unit).
- **Class:** `spec-gap`: the row deferred a choice the RFC could have made.
- **Action:** accepted by the maintainer, 2026-12-03; row 18.

## D-449 — The RLS check runs at a table's first use only, for now

- **Touches:** row 9 (`OPEN`) and §5.6's startup run.
- **Built:** the check runs at each table's first use. No startup run, which the Scope line, §1
  and §5.6 describe: the lifecycle has no list of a deps module's routes today. RFC 0091's startup checks give it one, and the startup run
  waits for that.
- **Evidence:** `test_each_table_a_statement_resolves_is_checked` (integration).
- **Class:** `discovery`: how the lifecycle could learn the routes was settled by finding that it
  cannot yet.
- **Action:** accepted by the maintainer, 2026-12-03; row 19.

## D-450 — The settings go as a separate statement

- **Touches:** row 14 (`OPEN`).
- **Built:** `set_config` runs as its own statement after `BEGIN`, not pipelined with the read.
  Measured over 5 rounds of 200 calls, the minimum of each round's median: an autocommit
  `SELECT 1` takes 82 µs bare and 270 µs with RLS; two statements in a transaction take 238 µs
  and 415 µs. Pipelining the settings with an autocommit read, as `fetch_all_scoped` already
  does, would recover most of that gap, and is a follow-up if an app's read latency needs it.
- **Evidence:** the measurement above, in the PR.
- **Class:** `discovery`: the row asked for the measurement to settle it.
- **Action:** accepted by the maintainer, 2026-12-03; row 20.

## D-451 — No route is marked "enforced by the database"

- **Touches:** row 13 (`LOCKED`), its "the wiring report marks it enforced by the database", the
  Scope line's "reported as enforced by the database", and §5.8.
- **Built:** no mark. No surface reports a route's tenancy today, so there is nothing to mark.
  An RLS route derives `tagged`, and the docs say that RLS is on, never that isolation is
  verified. Row 13's own decision, no new tier, stands.
- **Evidence:** a search for a per-route tenancy report found none.
- **Class:** `spec-gap`: the RFC assumed a report that does not exist.
- **Action:** halted on the `LOCKED` row and surfaced in the PR; accepted by the maintainer,
  2026-12-03; row 21.

## D-452 — An RLS route refuses any document cache

- **Touches:** nothing in the table covers this. It follows from row 2: no row is read without
  the settings.
- **Built:** a route with `rls=True` and any document cache is refused at wiring, code
  `postgres_rls_cache_refused`. Cache keys are row ids, not the tenant or the principal, so a
  cached row would be served to a caller no policy has checked. An earlier exemption for a cache
  scoped by tenant still leaked across principals and was removed.
- **Evidence:** `test_any_cache_is_refused` and `test_a_route_without_rls_keeps_its_cache`.
- **Class:** `spec-gap`.
- **Action:** accepted by the maintainer, 2026-12-03; row 22.

## D-453 — The check is "RLS active", on tables only, and kept per client

- **Touches:** row 10 (`ASSUMED`) and §5.6: the code `postgres_rls_not_enforced`, and the result
  "cached" for the process.
- **Built:**
  - The code is `postgres_rls_inactive`. The check proves the mechanism is on, not that the
    policies isolate anything, and the name says so.
  - A view is refused: RLS settings on a view do not say what its query reads.
  - A result is kept for the client that proved it, for as long as that client lives with its
    pool and stays open. A routed tenant's client rebuilt after a credential change, perhaps for
    another database, is checked again, and so is a client closed and initialized again.
- **Evidence:** `TestRlsActiveRules` and `TestRlsCheckResults` (unit),
  `test_a_reopened_client_is_checked_again` and `test_the_catalog_rules` (integration).
- **Class:** `discovery`: review found that a process-wide result outlives the database it
  proved.
- **Proposed row:** `ASSUMED` — **The check is "RLS active"** (`postgres_rls_inactive`), on
  tables only, and its result lasts as long as the client that proved it stays open in its pool.
  Overrides row 10's code and §5.6's caching. Awaiting the maintainer.

## D-454 — Setting names are compared without case

- **Touches:** row 4 (`ASSUMED`) and row 7.
- **Built:** Postgres folds a setting name's case, so names are recorded lowercased. Two names in
  a module that differ only in case are refused at wiring, and a carried value under another
  case is the same setting: a different value raises `postgres_session_settings_changed`.
- **Evidence:** `test_names_are_recorded_lowercased`,
  `test_two_names_that_differ_only_in_case_are_refused` (unit) and
  `test_a_name_in_another_case_is_the_same_setting` (integration).
- **Class:** `discovery`.
- **Proposed row:** `ASSUMED` — **Setting names are compared without case**, as Postgres does;
  two names differing only in case are refused at wiring. Narrows row 4. Awaiting the
  maintainer.

## Decision-row outcomes — 2026-12-03 (RFC 0088 P1, #1047)

| RFC | Row | Outcome | Grade | Decision | From |
|---|---|---|---|---|---|
| 0088 | 18 | Accepted | `ASSUMED` | A missing session value is `authentication` | D-448 |
| 0088 | 19 | Accepted | `ASSUMED` | The RLS check runs at a table's first use only, for now | D-449 |
| 0088 | 20 | Accepted | `ASSUMED` | The settings go as a separate statement | D-450 |
| 0088 | 21 | Accepted | `ASSUMED` | No route is marked "enforced by the database" | D-451 |
| 0088 | 22 | Accepted | `ASSUMED` | An RLS route refuses any document cache | D-452 |

---

# Unit 54 · RFC 0093 — the knowledge factor from the app's own verifier (#1061)

Branch `feat/knowledge-factor`, PR #1061. The RFC in full, in one PR: §5.1–§5.5, the tests in §6
and the docs in §7. Row 17 was `OPEN` and is settled here. No `LOCKED` row was departed from; one
entry reads row 9 where the row does not name Python's exception hierarchy.

**Drift count: 2**, both cosmetic: a refusal's wording and a test's file. Seven entries, D-455 to
D-461: two `discovery`, three `spec-gap`, two `drift`.

## D-455 — The default adapter reads the account twice, and is exported

- **Touches:** row 17 (`OPEN`).
- **Built:** `PasswordAccountKnowledgeFactor.logins` and `.verify` each read the active account,
  as §5.2 describes. The adapter is exported from `forze_identity.authn.adapters`; its
  configurable factory is not.
- **Evidence:** a default Argon2id verify (`PasswordConfig()`) measured 28 ms at the minimum of 5,
  31.6 ms at the median, so one more indexed read by `principal_id` buys nothing measurable to
  remove. The changelog's migration for direct constructors names the adapter, and the docs
  recipe points an app at it to wrap during a migration, so it has to be exported.
- **Class:** `discovery`: the row left both to implementation.
- **Proposed row:** `ASSUMED` — **The default reads the account in `logins` and again in
  `verify`**, one indexed read beside a ~30 ms Argon2 verify, and `PasswordAccountKnowledgeFactor`
  is exported, since the migration names it; its factory is not. Supersedes row 17. Awaiting the
  maintainer.

## D-456 — "Any other exception" is any `Exception`; a cancellation propagates uncounted

- **Touches:** row 9 (`LOCKED`). A reading of the row, not a departure from it.
- **Built:** `verify_knowledge`, shared by both adapters, classifies a `CoreException` by kind and
  then catches `Exception`. A `BaseException` that is not an `Exception`, such as
  `asyncio.CancelledError`, propagates without a count or `LOGIN_FAILED`. A cancelled check sends
  the caller no answer, so it is no oracle, and counting it would lock users out whenever a client
  disconnects mid-check. In the multi-factor login the ticket's attempt is claimed before the
  check, so a cancellation still spends it.
- **Evidence:** `test_a_cancelled_check_propagates_uncounted` fails if the catch widens to
  `BaseException`; the counted cases are pinned by
  `test_an_unclassified_error_from_the_check_is_counted_then_raised_as_it_is` and, in the
  multi-factor login, `test_a_failed_check_counts_on_every_key_of_the_ticket`.
- **Class:** `spec-gap`: the row says "any other exception" without naming the hierarchy.
- **Proposed row:** `LOCKED` — **Row 9's "any other exception" is any `Exception`**; a
  `BaseException` that is not one, a cancellation, propagates uncounted, since no answer reaches
  the caller. Narrows row 9. Awaiting the maintainer.

## D-457 — The password factor is classified by kind, outside the code-matching handler

- **Touches:** row 9 and §5.3, which has `_check` call `knowledge.verify` inside the existing
  handler.
- **Built:** `MfaAdapter.verify` sends a `PasswordFactor` to `_check_password`, which classifies
  through `verify_knowledge`. The handler matching `_WRONG_FACTOR_CODES` stays for TOTP, recovery
  codes and passkeys. Because that handler matches on `error.code`, it would have counted an
  `infrastructure` error carrying `code="invalid_credentials"`, and counted an unclassified error
  carrying that code twice.
- **Evidence:** `test_an_outage_of_the_apps_store_counts_nothing` and
  `test_a_failed_check_counts_on_every_key_of_the_ticket`, which asserts the exact list of failed
  keys and so fails on a double count.
- **Class:** `discovery`: the handler keys on codes, row 9 on kinds.
- **Proposed row:** none; this implements row 9.

## D-458 — Errors from `enrolled` and `logins` propagate uncounted

- **Touches:** nothing in the table covers this; row 9 governs `verify` only.
- **Built:** both adapters await `enrolled` and `logins` without catching: the error reaches the
  caller, nothing is counted and no event is emitted. No guess has been evaluated when these run,
  and counting would need the keys `logins` failed to return. In the multi-factor login, `logins`
  is read before admission, where the account was read before, so its failure spends no attempt.
- **Evidence:** by construction; no dedicated test.
- **Class:** `spec-gap`.
- **Proposed row:** `ASSUMED` — **`enrolled` and `logins` are not checks**: an error from either
  propagates uncounted, with no event, and in the multi-factor login spends no attempt. Awaiting
  the maintainer.

## D-459 — Blank logins are dropped by the caller as well as by the default

- **Touches:** rows 7 and 8 (`ASSUMED`).
- **Built:** both adapters skip a blank entry of `logins()` before `login_digest`, as the code
  before skipped a blank username or email; the default returns only non-blank logins. A custom
  adapter returning `""` would otherwise charge `login_digest("")`, one key shared by every
  principal whose adapter has that bug.
- **Evidence:** by construction; no dedicated test.
- **Class:** `spec-gap`.
- **Proposed row:** `ASSUMED` — **A check counts on the key of each non-blank login `logins`
  returns.** Narrows row 7. Awaiting the maintainer.

## D-460 — The default factory's refusal names the remedy

- **Touches:** §5.5, "raises `internal` without `kernel.password`, as the adapter's factory does
  today".
- **Built:** still `internal`; the message now reads "The password account knowledge factor
  requires kernel.password; or give the route a knowledge_factors entry", and the module-level
  check adds "(a reauthentication route with a knowledge_factors entry does not)".
- **Evidence:** `test_the_factory_refuses_to_build_without_a_password_service`.
- **Class:** `drift`: the wording changed, the behaviour did not.
- **Proposed row:** none.

## D-461 — The passkey-then-password end-to-end test sits with the passkey tests

- **Touches:** §6, which names `test_authn_mfa_login.py`.
- **Built:** `test_the_apps_own_secret_completes_a_passkey_login_without_a_password_account` is in
  `test_authn_passkeys.py`, which holds the passkey ceremony helpers. The family-rule test is in
  `test_authn_mfa_login.py`.
- **Evidence:** both pass; dropping the module's override hand-off fails the passkey test.
- **Class:** `drift`: placement only.

---

# Unit 55 · RFC 0096 P1 — the edge guard (#1062)

Branch `feat/edge-guard`, PR #1062. §5.1–§5.3 and §5.5–§5.7: the guard, its `Host` and `Origin`
checks, the headers, the refusal rendering, the construction checks and `check_edge_guard`. Row
16 was `OPEN` and is settled here. No `LOCKED` row was departed from.

**Drift count: 1**, a parameter's name. Twelve entries, D-462 to D-470, D-516, D-570 and
D-571: one `irreducible`, three `discovery`, seven `spec-gap`, one `drift`.

## D-462 — The Scalar docs page sends its own Content-Security-Policy

- **Touches:** row 16 (`OPEN`), §5.5 "No default CSP", §9's risk that a strict CSP breaks the
  docs page, and §10.
- **Built:** `scalar_docs()` sets a policy naming Scalar's CDN path, its inline scripts by
  sha256 hash, `fonts.scalar.com`, `data:` and `https:` images, and the origin of an absolute
  `openapi_url`. The guard only fills a missing header, so the page keeps it under an app's strict
  policy. Restricting where the docs are served would leave the page blank under the guard's own
  policy, with no way to scope a policy per path.
- **Evidence:** `TestTheDocsPage` (two tests). In headless Chromium against uvicorn, under an app
  policy of `default-src 'self'; frame-ancestors 'none'`, the page rendered in full with no CSP
  violation. With the app's policy applied to it instead, it rendered blank. Dropping the fonts
  host or `https:` images logged 16 violations.
- **Class:** `irreducible`: which hosts Scalar loads from is known only by loading it.
- **Proposed row:** `ASSUMED` — **The Scalar docs page sends its own CSP**, naming Scalar's CDN
  path, `fonts.scalar.com`, its inline scripts by hash and the origin of an absolute document URL;
  the guard keeps it. A Scalar release loading from another host needs it widened. Supersedes row
  16. Awaiting the maintainer.

## D-463 — An `origins` entry with its default port is refused

- **Touches:** §5.7 and rows 3 and 5.
- **Built:** `https://app.example:443` or `http://…:80` in `origins` raises `configuration`.
  `OriginAllowlist` keeps an explicit default port in its normalized entry, while a browser
  serializes `Origin` without it, so the entry would match no browser and every unsafe request
  from the app's own pages would be refused.
- **Evidence:** `test_origins_must_be_exact_distinct_web_origins`, two cases.
- **Class:** `spec-gap`.
- **Proposed row:** `ASSUMED` — **An `origins` entry names no default port**; one that does is a
  configuration error. Awaiting the maintainer.

## D-464 — Only `http` and `https` origins are the app's own

- **Touches:** §5.7 and row 3.
- **Built:** an `origins` entry with another scheme, such as `ws://app.example`, raises
  `configuration`. `OriginAllowlist.parse` accepts any scheme, and the guard cannot derive the
  default-port `Host` for a scheme with no default port.
- **Evidence:** `test_origins_must_be_exact_distinct_web_origins`, one case.
- **Class:** `spec-gap`.
- **Proposed row:** `ASSUMED` — **`origins` entries are exact `http` or `https` origins.** Narrows
  row 3. Awaiting the maintainer.

## D-465 — `Origin` must be exactly a serialized origin before it can match

- **Touches:** row 4 (`LOCKED`), its "malformed origins never match". This implements it.
- **Built:** the header must appear once and equal its own normalized form
  (`scheme://host[:port]`, lowercase, no path, slash, userinfo or empty port) before it is compared
  with `origins` and `cross_origins`. `OriginAllowlist.allows` drops a path or userinfo first,
  because it also reads a `Referer`, so without this `http://localhost:5180/path` passed a loopback
  range.
- **Evidence:** `test_anything_else_is_refused`.
- **Class:** `discovery`.
- **Proposed row:** none; row 4 says it.

## D-466 — A template is checked against a route by sampling its parameters

- **Touches:** row 9 and §5.7's third startup check.
- **Built:** a `no_origin_paths` template matches a route when it matches the route's effective
  path with each `{param}` replaced by a sample (`1`, or a zero UUID for a `uuid` convertor), under
  every reading the guard uses: the full path, and the path relative to the root path.
- **Evidence:** `test_an_exempt_template_must_match_a_route` and
  `test_a_mounted_app_is_checked_at_its_own_level`.
- **Class:** `spec-gap`: the RFC says a template must match a route, not how two templates
  compare.
- **Proposed row:** `ASSUMED` — **A template matches a route when it matches the route's path
  with a sample value per parameter.** A template with a narrower convertor than its route
  (`{id:uuid}` against `{id}`) is refused, though it matches some requests. Awaiting the
  maintainer.

## D-467 — `no_store_prefixes` read the path as the templates do

- **Touches:** nothing in the table covers this; §5.5 says "segment boundary" only.
- **Built:** a prefix matches the full path or the path relative to `root_path`, on a segment
  boundary.
- **Evidence:** `test_no_store_reads_the_path_relative_to_the_mount`.
- **Class:** `spec-gap`.
- **Proposed row:** `ASSUMED` — **`no_store_prefixes` match the full path or the path relative to
  the root path, on a segment boundary.** Awaiting the maintainer.

## D-468 — `no-referrer` is refused anywhere in a policy list

- **Touches:** row 15.
- **Built:** `referrer_policy` is refused when any comma-separated token is `no-referrer`, in any
  case, since a header may list fallbacks.
- **Evidence:** `test_header_settings_are_checked`, three cases.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-469 — A WebSocket refusal names its code as the close reason

- **Touches:** row 8, which fixes the close code only.
- **Built:** the 1008 close carries `edge_host_refused` or `edge_origin_refused` as its reason.
- **Evidence:** `test_a_wrong_host_or_a_foreign_origin_is_closed_before_accept`.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-470 — `build_core_exception_response` keeps its first parameter's name

- **Touches:** §5.6, which writes `build_core_exception_response(error, scope, *, status=None)`,
  and row 13.
- **Built:** `build_core_exception_response(exc, scope=None, *, status=None)`: renaming `exc` to
  `error` would break a keyword caller for nothing.
- **Evidence:** `TestStatusKeyword`.
- **Class:** `drift`.
- **Proposed row:** none.

## D-516 — The docs page may connect to the app's API servers

- **Touches:** row 16 (`OPEN`), D-462.
- **Built:** the docs page's `connect-src` also names the origin of each absolute URL in the
  app's `servers`, which FastAPI writes into the document and Scalar's requests go to. Before
  it, the page's own policy blocked a request to an API server on another origin, where the
  page had sent no policy at all. A templated URL, or one whose host is not a plain host and
  port, is left out, so a server entry cannot extend or end the source list.
- **Evidence:** `test_edge_guard.py::test_the_apps_api_servers_are_allowed_to_connect` failed
  before the change.
- **Class:** `discovery`, from a review of the PR.
- **Proposed row:** none; D-462's row gains "and the app's API servers" if accepted.

## D-570 — The docs page may connect to its document's sign-in endpoints

- **Touches:** row 16 (`OPEN`), D-462, D-516.
- **Built:** `connect-src` also names the origins of each OAuth flow's `tokenUrl` and
  `refreshUrl`, and of each OpenID Connect discovery URL, in the security schemes of the app's
  own document. Before it, an OAuth password flow with a token endpoint on another origin could
  not sign in from the page, where the page had sent no policy at all. Arbitrary `https:` origins
  stay out. A token endpoint the page learns only from a discovery document is still blocked when
  it is on another origin, since the page's policy is written before the browser reads that
  document.
- **Evidence:** `test_edge_guard.py::test_the_token_endpoints_of_the_documents_oauth_schemes_are_allowed_to_connect`
  failed before the change; dropping the call, the `refreshUrl` key or the OpenID Connect branch
  each failed it.
- **Class:** `discovery`, from a review of the PR.
- **Proposed row:** none; D-462's row gains "and its document's sign-in endpoints" if accepted.

## D-571 — `connect_origins=` names origins the page cannot read from the app's document

- **Touches:** row 16 (`OPEN`), D-570.
- **Built:** `register_scalar_docs` and `scalar_docs` take `connect_origins`, more origins the
  page's `connect-src` names. The page reads security schemes from the app's own document only,
  so a page pointed at a document served elsewhere, or an OpenID Connect provider whose token
  endpoint is on another origin, had no way to sign in. Each entry must be a plain `http` or
  `https` origin; a path, another scheme, a template or a source-list separator is refused at
  registration as `configuration` (`scalar_docs_connect_origin`), since a silently dropped entry
  would leave the operator with a sign-in that fails in the browser.
- **Evidence:** `test_origins_named_for_another_document_are_allowed_to_connect` and
  `test_a_connect_origin_that_is_not_a_plain_origin_is_refused` (six entries) failed before the
  change. Dropping the origins from the policy, loosening the check to any parseable URL, or not
  passing them from the registration each failed a test.
- **Class:** `spec-gap`, from a review of the PR.
- **Proposed row:** none; D-462's row gains "and the origins `connect_origins=` names" if
  accepted.

---

# Unit 56 · RFC 0097 P1 — a session token with static credentials (#1063)

Branch `feat/s3-session-token`, PR #1063. §5.1, its tests and the S3 docs paragraph.

**Drift count: 0.** Two entries, D-471 and D-472: one `spec-gap`, one `discovery`.

## D-471 — `S3Client.initialize` takes `session_token` keyword-only

- **Touches:** row 14's field list; the signature's shape is not in the table.
- **Built:** `initialize(endpoint, access_key_id=None, secret_access_key=None, config=None, *,
  session_token=None)`, so no existing positional call changes meaning. `S3StartupHook`,
  `s3_lifecycle_step`, `S3Settings`, `S3RoutingCredentials` and `S3ConnectionOpts` carry it as a
  plain field.
- **Evidence:** `test_session_token_passed_with_the_pair` and
  `test_s3_startup_hook_initializes_client`.
- **Class:** `spec-gap`: the RFC names the parameter, not its position.
- **Proposed row:** none.

## D-472 — Only RustFS checks the session token

- **Touches:** §6's P1 integration test, "if either answers it; which one does is checked first".
- **Built:** both RustFS and floci answer STS `AssumeRole`. RustFS refuses an S3 call whose token
  is missing or wrong; floci accepts a wrong token, no token and an unknown key id. Upload,
  download and list with `AssumeRole` credentials run on both; the refusal of a pair without its
  token runs on RustFS only.
- **Evidence:** `test_temporary_credentials_upload_download_and_list` and
  `test_the_pair_without_its_token_is_refused`.
- **Class:** `discovery`: only probing the servers showed which one checks the token.

---

# Unit 57 · RFC 0094 — several WebAuthn relying parties on one authn route (#1064)

Branch `feat/webauthn-relying-parties`, PR #1064. The RFC in full, in one PR: §5, the tests in §6
and the docs in §7. Row 8 was `OPEN` and is settled here. No `LOCKED` row was departed from. Row
22's claim that Firestore reads a missing `rp_id` as `None` has no test: Firestore has no passkey
battery to extend.

**Drift count: 0.** Seven entries, D-473 to D-479: two `discovery`, five `spec-gap`.

## D-473 — `/reauthenticate/options` takes an optional body holding `origin`

- **Touches:** row 8 (`OPEN`), rows 6 and 7.
- **Built:** the operation's input is a new `AuthnReauthenticateBeginRequestDTO(origin: str | None
  = None)`, exported from `forze_kits.aggregates.authn`. The route accepts no body, an empty one,
  `{}` or `null`, as before, and fills `origin` from the `Origin` header when the body leaves it
  unset. A body value wins, as on the other three start routes. The handler takes
  `AuthnReauthenticateBeginRequestDTO | None`, so a direct `run_operation(..., None)` keeps
  working.
- **Evidence:** `tests/unit/test_forze_fastapi/test_routes_authn_passkeys.py::test_the_ceremony_starts_take_the_origin_header_when_the_body_has_none`
  (no body and `{}`) and `::test_an_origin_in_the_body_wins_over_the_header`. The existing no-body
  recheck test still passes. A handler that stops passing `origin` fails the body-wins test.
- **Class:** `spec-gap`: the row left the shape open and asked only that today's no-body call keep
  working.
- **Proposed row:** `ASSUMED` — **`reauthenticate_begin` takes an optional body
  `AuthnReauthenticateBeginRequestDTO(origin)`**; no body, `{}` or `null` is still accepted, and
  the `Origin` header fills it as on the other start routes. Supersedes row 8. Awaiting the
  maintainer.

## D-474 — The passkey listing learns the primary's id from the wiring

- **Touches:** row 19.
- **Built:** `WebAuthnCredentialLifecycleAdapter` holds no `WebAuthnConfig`, so it cannot read a
  `NULL` `rp_id` as the primary's id on its own. It and `ConfigurableWebAuthnCredentialLifecycle`
  gain an optional `primary_rp_id: str | None = None`, which `AuthnDepsModule` wires from the
  passkey config's `rp_id`. `WebAuthnCredentialInfo.rp_id` and `AuthnWebAuthnCredentialDTO.rp_id`
  are `str | None`: `None` only for a hand-built lifecycle adapter without `primary_rp_id`, over a
  row that predates the column. A required field would have broken every hand-built adapter.
- **Evidence:** `tests/unit/test_forze_identity/authn/test_webauthn_mock_store.py::test_each_passkey_keeps_its_relying_party_and_a_row_without_one_is_the_primarys`,
  and the same scenario on Postgres and Mongo (`run_relying_party_scenario` in
  `tests/support/webauthn_conformance.py`). Listing `row.rp_id` as stored fails it.
- **Class:** `discovery`: the RFC assumed the listing could see the primary's id, and the adapter
  that lists has no config.
- **Proposed row:** `ASSUMED` — **The deps module passes the primary's id to the passkey listing
  as `primary_rp_id`**, which reads `NULL` as it; `rp_id` is `str | None` on the info and DTO, and
  `None` only from a hand-built adapter without it. Amends row 19. Awaiting the maintainer.

## D-475 — The relying-party checks open each verification, and close the credential lookup

- **Touches:** rows 1, 12 and 20.
- **Built:** `finish_registration` and `verify_webauthn` first resolve the ceremony's relying party
  from the ceremony row, where an absent `rp_id` reads as the primary. A relying party no longer
  configured is refused at step `relying_party`, before the client data is read. Step 4 checks the
  origin against that relying party's origins only, and step 5 its RP id hash. The stored
  passkey's relying party is compared right after the lookup by credential id; a mismatch is
  refused at step `relying_party`, and a `NULL` stored `rp_id` reads as the primary. Every refusal
  stays the uniform `invalid_credentials`.
- **Evidence:** `tests/unit/test_forze_identity/authn/test_webauthn_relying_parties.py::TestCeremonies`:
  a passkey of another relying party, nested ids, another relying party's hash, a registration
  answered from another relying party, a ceremony begun before the upgrade, and a removed
  relying party. Checking step 4 against every relying party's origins fails the nested-ids test;
  dropping the stored passkey's comparison fails the cross-relying-party test and the store
  scenario.
- **Class:** `spec-gap`: the RFC fixes what is checked, not the order or the step names.
- **Proposed row:** none.

## D-476 — The origin reaches the adapter verbatim, which alone reads `null` and empty as absent

- **Touches:** rows 5 and 6.
- **Built:** the route copies the `Origin` header as it arrives, or `None` without one, into the
  DTO. `WebAuthnConfig.relying_party(origin)` is the one place that reads `None`, `""` and
  `"null"` as absent (`webauthn_origin_required`) and an unlisted origin as
  `webauthn_origin_unknown`. With no extra relying parties it returns the primary without reading
  the origin. Every start resolves its relying party before it writes a ceremony, so a refused
  start leaves no row.
- **Evidence:** `test_webauthn_relying_parties.py::TestSelection` (all three starts, no ceremony
  written), `test_webauthn_config.py::test_with_extra_relying_parties_no_origin_or_an_unknown_one_is_refused`
  and `test_routes_authn_passkeys.py::test_a_null_or_missing_origin_counts_as_none`. A selection
  that ignores the origin fails them.
- **Class:** `spec-gap`: the RFC names the absent values, not which layer reads them.
- **Proposed row:** none.

## D-477 — An extra relying party checks itself, and shows the primary's name without its own

- **Touches:** rows 3 and 18.
- **Built:** `WebAuthnRelyingParty` (attrs, frozen) runs the primary's RP id and origin checks
  against its own id in its own `__attrs_post_init__`, and refuses an empty `rp_name`.
  `WebAuthnConfig` also refuses a value in `extra_relying_parties` that is not a
  `WebAuthnRelyingParty`, an id named twice (the primary's included), and an origin under two
  relying parties. Every refusal is `configuration` with code `webauthn_config_invalid`, the code
  the primary's checks already use. An extra relying party's `rp_name` stays `None` on the object,
  and the options show the configuration's `rp_name` in its place.
- **Evidence:** `test_webauthn_config.py` (duplicate id, duplicate origin, a value of another type,
  each relying party's own checks, nested ids with disjoint origins) and
  `test_webauthn_relying_parties.py::TestCeremonies::test_an_extra_relying_partys_own_name_is_shown`.
  Allowing a duplicate id, allowing a duplicate origin and skipping an extra's own checks each
  fail a test.
- **Class:** `spec-gap`: the rows list the refusals, not where they run or their code.
- **Proposed row:** none.

## D-478 — The software authenticator refuses a foreign RP id as a `SecurityError`

- **Touches:** row 21.
- **Built:** `SoftwareAuthenticator.create` and `get` refuse options whose RP id is neither the host
  of the origin nor a parent of it, raising `ValueError("SecurityError: ...")`, as its existing
  refusal of an excluded credential raises `ValueError("InvalidStateError ...")`. No Public Suffix
  List.
- **Evidence:** `tests/unit/test_forze_identity/authn/test_software_authenticator.py`: its own host
  and a parent pass; `other.example.com`, `ample.com`, `example.co` and `localhost` are refused on
  both create and get. Turning the rule off fails it.
- **Class:** `spec-gap`: the RFC does not name the exception.
- **Proposed row:** none.

## D-479 — A registration start reads the principal's passkeys once

- **Touches:** rows 13 and 14.
- **Built:** `begin_registration` reads every passkey of the principal once, and derives from that
  read both the active count at the relying party and the handle (its first passkey there, revoked
  or not). It used to query twice.
- **Evidence:** `test_webauthn_relying_parties.py::TestPerRelyingParty::test_the_handle_is_the_first_passkeys_at_that_relying_party`
  and `::test_the_most_passkeys_are_counted_at_each_relying_party`. A handle not kept per relying
  party, and a count over every relying party, each fail one.
- **Class:** `discovery`: filtering per relying party made the second query redundant.
- **Proposed row:** none.

---

# Unit 58 · RFC 0092 row 28 — the purge of expired sessions (#1065)

Branch `feat/session-purge`, PR #1065. Row 28's own change, which the row requires before or with
P1. Its constraint is met as written: rows are kept a stated retention past expiry, a retention of
zero or less is refused, and the detection horizon is documented. No `LOCKED` row was departed
from.

**Drift count: 0.** Six entries, D-480 to D-485: four `spec-gap` (one with a `discovery` about
its cost), one `discovery`, one `irreducible`.

## D-480 — Sessions are deleted a retention after expiry, every row alike

- **Touches:** row 28.
- **Built:** `authn_session_purge_lifecycle_step(retention=timedelta(days=30), ...)` deletes
  `authn_token_sessions` rows whose `expires_at` is at or before `utcnow() - retention`, through
  the document ports, on the challenge purge's loop. Every row waits the same retention: rotated,
  revoked, or a family head left to expire. A rotation writes a new row and marks the old one
  `rotated_at`/`replaced_by`; a replay finds the old row by `refresh_digest` and is reuse while
  that row exists, because the rotated check runs before the expiry check. Revoked and
  never-rotated rows gain nothing by going earlier: both answer an authentication error with or
  without the row, and deleting them first would need a second filter for no change in the bound.
- **Evidence:** `tests/support/session_purge_conformance.py::run_session_purge_scenario`, on the
  mock document store (`test_session_purge_step.py`), Postgres
  (`test_pg_token_lifecycle_refresh.py::test_the_session_purge_keeps_a_rotated_row_for_its_retention`)
  and Mongo (`test_mongo_session_purge.py`): after a tick, a rotated token whose row expired inside
  the retention is still `RefreshTokenReuseError` and its family's live session is revoked; past
  the retention the row is gone and the replay is a plain authentication error. Ignoring the
  retention and deleting nothing each fail on all three.
- **Class:** `spec-gap`: row 28 requires a retention and leaves which rows, and how, to the purge.
- **Proposed row:** `ASSUMED` — **The session purge deletes every session row a stated retention
  after its `expires_at`, whatever its state**, on the challenge purge's loop and batch shape.
  Awaiting the maintainer.

## D-481 — The retention defaults to 30 days, so a replay is caught for 37

- **Touches:** row 28 and §5.4.
- **Built:** `retention` defaults to 30 days and is configurable per step. A replayed rotated token
  is caught as reuse until its refresh lifetime plus the retention have passed since it was
  issued, 37 days with the default 7-day lifetime, plus up to one tick. After the tick that
  deletes its row it is refused as an invalid refresh token, and nothing is revoked. The authn page
  says so under "Purge expired sessions". The replay that matters is a legitimate client coming
  back with a token a thief already refreshed: it is what revokes the thief's family, which the
  thief can keep alive by refreshing. Thirty days covers a month away.
- **Evidence:** `test_session_purge_step.py::test_it_purges_sessions_past_their_retention_on_an_interval_and_stops`
  pins the default: rows 31 days past expiry are deleted, rows 29 days past it are kept.
- **Class:** `spec-gap` for the default; `discovery` for its cost. §5.4's "about 670 rows ... a few
  milliseconds a scan" for a client refreshing nonstop counts the 7-day lifetime alone. With the
  retention it is about 96 × 37 ≈ 3,550 rows, about 30 ms a scan by §5.4's own table. Still
  bounded, and `retention=` trades it down.
- **Proposed row:** `ASSUMED` — **The session purge keeps rows 30 days past expiry by default**,
  configurable per step. A rotated token's replay is caught for its refresh lifetime plus the
  retention, 37 days at the defaults. A store that scans then holds about 3,550 rows per client
  refreshing nonstop. Awaiting the maintainer.

## D-482 — A retention of zero or less is refused when the step is built

- **Touches:** row 28.
- **Built:** `authn_session_purge_lifecycle_step` raises `configuration` for a retention of zero or
  less, before any step exists. Any positive value is accepted: the horizon is documented, and a
  higher floor would be a second policy nobody asked for.
- **Evidence:** `test_it_refuses_a_retention_that_would_end_reuse_detection_at_expiry` (zero and
  negative). Removing the refusal fails it.
- **Class:** `spec-gap`.
- **Proposed row:** none; D-480's row covers it.

## D-483 — The session spec declares an `expires_at` index

- **Touches:** nothing in the table covers this.
- **Built:** `session_spec.required_indexes` gains `DocumentIndex(fields=("expires_at",))`, as
  `challenge_spec` has for its purge. A plain index is recommended, not required:
  `forze schema diff --specs` prints it for an existing table, and startup does not refuse one
  without it. The Postgres identity recipe carries the rendered line.
- **Evidence:** `test_document_schema_docs.py::test_the_identity_recipe_prints_the_render_of_its_tables`
  fails when the index is dropped; `test_pg_identity_docs_ddl.py` validates the recipe's DDL.
- **Class:** `spec-gap`: without it every Postgres tick sorts the whole sessions table.
- **Proposed row:** none.

## D-484 — One purge loop and one delete helper serve challenges and sessions

- **Touches:** nothing in the table covers this.
- **Built:** `_PurgeStartup` takes the spec, loop name, label and retention; the challenge step
  passes `challenge_spec` and a zero retention, so its behaviour and loop name are unchanged.
  `challenge_store.purge_expired_challenges`, never exported, became
  `adapters/_utils.purge_expired(qry, cmd, *, limit, before)`.
- **Evidence:** `test_challenge_purge_step.py` and the challenge scenario on the mock, Postgres and
  Mongo pass.
- **Class:** `irreducible`: two copies of the loop would drift.
- **Proposed row:** none.

## D-485 — The mock's stand-in token lifecycle is not purged

- **Touches:** row 28's "for every backend".
- **Built:** nothing. `MockTokenLifecyclePort` keeps its sessions in `MockState.identity`, not in
  `session_spec` documents, so the step never reaches them. The real `TokenLifecycleAdapter` over
  the mock document store is purged. Firestore has no leg, as the challenge purge has none; the
  purge uses the same `find_many` and `kill_many` calls.
- **Evidence:** read from `src/forze_mock/adapters/identity/authn.py`.
- **Class:** `discovery`: the stand-in is not a document backend.
- **Proposed row:** none. Whether the stand-in should mirror the purge is the maintainer's call.

# Unit 59 · RFC 0095 P1 — per-source limits on password and passkey logins (#1066)

Branch `feat/source-limits`, PR #1066. §5.1–§5.7 for the password and passkey logins: edge
derivation and `trusted_proxies`, the context accessor, the port with both stores, the module and
mock wiring, `SOURCE_LIMITED`, the pair-keyed lockout with its backstop and familiar sources, the
concurrency witness, and the docs with the KMS unlock. Rows 22 and 25 were `OPEN` and are settled
here. One `LOCKED` row was departed from, by the maintainer's decision: D-562 keeps a refused
attempt's unit, where row 2 gives it back. D-499 implements row 3 more fully than the first build
did.

Known limits, not built: an operator's `forget`, or an eviction from the in-process store, while
a check is in flight lets that check's give-back land on the new count when it succeeds: up to
`threshold` extra failed attempts per clearing, adding up over repeated clearings in a window. IPv4
clients translated into one NAT64 /96 share one /64 source. An `AuthnOrchestrator` built by hand
with a limiter and no `client_address` limits nothing, without a warning.

**Drift count: 1.** Twenty entries, D-486 to D-503, D-562 and D-580: thirteen `discovery`, five
`spec-gap`, one `irreducible`, one `drift`. The drift is the maintainer's: a refused attempt keeps
its unit (D-562).

## D-486 — Under a multi-factor policy a passed first factor makes its pair familiar; the ticket keeps the bare key

- **Touches:** row 22 (`OPEN`) and §5.7 "MFA tickets".
- **Built:** with a source limit, a lockout and an address, first-factor failures count on the
  pair key and the backstop for password and passkey logins. A login completed in one step resets
  the pair key and marks it familiar, as §5.7 says. On a route with a multi-factor policy
  (`completes_login=False`) the same happens when the first factor passes; the bare login key is
  not reset and no `LOGIN_SUCCEEDED` is emitted. The ticket keeps the bare first-factor key it
  carries today, so second-factor failures count on the bare key and the principal key as now, and
  a password after a passkey counts on the account's bare login keys. `mfa.py`, the kit handlers
  and `MfaPort.begin` are untouched. Carrying the pair key in the ticket, and marking at
  completion, needs the MFA adapter and the kit's handlers to learn both, in files another open PR
  rewrites, and P2 wraps MFA verification anyway. Only a client that passed the first factor from
  that pair can make it familiar, and familiarity only skips the backstop for that pair. Without
  it, a multi-factor route would never mark the owner's source familiar, and a distributed attack
  on the backstop would lock the owner out. The authn page and `SourceLimitConfig.familiar_for`
  say so.
- **Evidence:** `test_authn_source_limit.py::TestPairKeys::test_mfa_first_factor_marks_the_pair_familiar_and_leaves_the_bare_key`
  fails when the pass path is gated on `completes_login`.
- **Class:** `spec-gap`: the ticket design assumed the MFA adapter changed in P1.
- **Proposed row:** `ASSUMED` — **In P1 a ticket keeps the bare first-factor key, and under a
  multi-factor policy a passed first factor resets its pair key and marks it familiar.** P2, which
  wraps MFA verification, may move the ticket to the pair key and the mark to completion.
  Supersedes row 22's ticket default. Awaiting the maintainer.

## D-487 — A tenant-aware counter route is refused when the limiter is first built

- **Touches:** row 25 (`OPEN`).
- **Built:** `ConfigurableSourceLimit` resolves the counter for `source_limit_counter_route` and
  raises `configuration` (`source_limit_route_tenant_aware`) when its backend is tenant-aware. The
  authn module cannot read another module's counter config when it is built, so the refusal comes
  at the first check. It reads the backend's `tenant_aware` flag, so a route that splits per tenant
  another way, such as a Postgres relation resolved per tenant or a client routed per tenant, is
  not caught.
- **Evidence:** `test_source_limit_wiring.py::test_a_tenant_aware_counter_route_is_refused`.
- **Class:** `spec-gap`: the row turned on whether the config is readable at wiring, and it is not.
- **Proposed row:** `ASSUMED` — **A tenant-aware source-limit counter route is refused with
  `source_limit_route_tenant_aware` when the limiter is first built**, from the backend's
  `tenant_aware` flag. Supersedes row 25. Awaiting the maintainer.

## D-488 — The warning for an `http` check without an address lives in the identity plane's factory

- **Touches:** row 20.
- **Built:** `ConfigurableAuthn` hands the orchestrator a reader over
  `ctx.inv_ctx.get_client_address` that warns once per process when it returns `None` on the
  `http` surface. The orchestrator, in the integrations layer, cannot see the surface. The mock
  module passes the plain accessor, and an app's own check through `SourceLimitDepKey` reads the
  address itself.
- **Evidence:** `test_source_limit_wiring.py::test_a_check_on_http_without_an_address_warns_once`.
- **Class:** `discovery`.
- **Proposed row:** none.

## D-489 — `SOURCE_LIMITED` carries what `LOGIN_LOCKED` carries, beside `source`

- **Touches:** row 19.
- **Built:** the orchestrator emits `SOURCE_LIMITED` with `details["source"]`, 16 hex characters
  of the source's digest, plus what `LOGIN_LOCKED` carries on the same path: `login_digest` for a
  password, `method` and `credential` for a passkey. The logging sink logs it at warning, as it
  does `LOGIN_LOCKED`.
- **Evidence:** `test_authn_source_limit.py::TestEvents`;
  `test_authn_event_sinks.py::test_operator_relevant_kinds_log_at_warning[SOURCE_LIMITED]`.
- **Class:** `spec-gap`: the row names the `source` detail only.
- **Proposed row:** none.

## D-490 — `client_address` takes the scope and parsed proxies

- **Touches:** §5.1's sketch `client_address(scope, headers, trusted)`, and row 6.
- **Built:** `client_address(scope, trusted, *, forwarded_header=...)` reads every instance of the
  header from `scope["headers"]`, and takes a `TrustedProxies` parsed once, keeping the parsing off
  the request path.
- **Evidence:** `tests/unit/test_forze_fastapi/test_client_address.py`.
- **Class:** `discovery`.
- **Proposed row:** none.

## D-491 — The in-process store never goes below zero and never creates on `decr`

- **Touches:** §5.5, §9 and row 15.
- **Built:** the private counter keeps the counter contract's ttl rules for `incr`, `incr_batch`
  and `reset`. Its `decr` does nothing on a missing entry, as §5.5 says, and stops at zero. So it
  runs the counter battery's checks that need no negative values; the checks that decrement an
  absent counter, and the int64-domain checks, are left out on purpose.
- **Evidence:** `test_source_limit_memory_counter.py`.
- **Class:** `discovery`: §5.5's no-entry rule and §6's "passes the counter battery" cannot both
  hold in full.
- **Proposed row:** none.

## D-492 — The new dep key joins the identity plane's exemption, and its bound runs in the counter battery

- **Touches:** nothing in the table covers this.
- **Built:** `authn_source_limit` joins the other `authn_*` keys in the no-engine-matrix exemption,
  and the mock-coverage guard lists it as an opt-in that must register when enabled. The
  reservation bound is a check in the counter battery
  (`check_source_limit_reserves_before_the_check`), so it runs on the mock, Postgres, Redis, Mongo
  and Firestore legs and on the in-process store.
- **Evidence:** `just quality -s`, `tests/unit/test_mock_coverage_guard.py` and the counter battery
  legs.
- **Class:** `discovery`.
- **Proposed row:** none.

## D-493 — `source_limit_counter_route` without `source_limit` is refused

- **Touches:** nothing in the table covers this.
- **Built:** `AuthnDepsModule` and `MockDepsModule` raise `configuration`
  (`source_limit_route_without_config`), where the route would otherwise wire no limit silently.
- **Evidence:** `test_source_limit_wiring.py::test_a_route_without_a_config_is_refused`.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-494 — The code and the event kind are documented in the identity contracts reference

- **Touches:** §7, which puts them in the errors and events references.
- **Built:** `errors.md` lists kinds, not codes, and no page lists event kinds, so `source_limited`
  and `SOURCE_LIMITED` go in the `SourceLimitPort` row of `reference/contracts/identity.md` and the
  authn page's section, where `login_locked` lives.
- **Evidence:** the docs diff.
- **Class:** `discovery`.
- **Proposed row:** none.

## D-495 — A cancellation during the give-back propagates

- **Touches:** row 16, "an error or cancellation during the give-back is logged and never raised".
- **Built:** `SourceLimiter._give_back` logs and swallows an `Exception`, so the check's outcome
  stands, and logs then re-raises `asyncio.CancelledError`. A swallowed cancellation lets the task
  run on as if never cancelled, and `asyncio.timeout` or a `TaskGroup` would misread it. The unit
  is lost until the window ends either way.
- **Evidence:** `TestReservation::test_a_cancellation_during_the_give_back_propagates` fails without
  the `raise`; `::test_a_failing_give_back_is_logged_and_the_outcome_stands`.
- **Class:** `irreducible`.
- **Proposed row:** `ASSUMED` — **An error during the give-back is logged and never raised; a
  cancellation there is logged and propagates.** Supersedes row 16. Awaiting the maintainer.

## D-496 — The integration witness runs at the limiter, five attempts wide

- **Touches:** §6's concurrency witness against Redis and Postgres.
- **Built:** the 50-attempt witness runs through the orchestrator on the in-process store and the
  mock counter (`TestTheConcurrencyWitness`). On real backends, the battery check runs five
  concurrent attempts from one fresh source at threshold 2: exactly two fail and three are
  refused, on Redis, Postgres, Mongo and Firestore. The Redis leg's pool has five connections, and
  a ten-wide burst failed on pool exhaustion instead of the counter's answers.
- **Evidence:** the four integration counter conformance files. A count taken after the check
  fails the battery check on the mock leg and the in-process store.
- **Class:** `discovery`.
- **Proposed row:** none.

## D-497 — The DST leg counts failed checks from the History over one window per run

- **Touches:** §6's DST and row 27.
- **Built:** `test_authn_source_limit_dst.py` runs wrong-password logins from three addresses over a
  verifier that sleeps on the simulated clock. The oracle counts failed checks per source from the
  History, over a one-day window that spans the run, since the History does not carry the
  reservation's bucket. A second leg patches in a limiter that counts after the check and requires
  the oracle to fire.
- **Evidence:** both legs pass; counting after the check fails
  `test_no_source_gets_past_its_threshold`.
- **Class:** `discovery`.
- **Proposed row:** none.

## D-498 — TOTP's unpaired principal key is not tested again here

- **Touches:** §6, "TOTP still counts on the unpaired principal key".
- **Built:** nothing. Only the first-factor orchestrator receives the limiter and pair keys; the
  TOTP, recovery-code, MFA and reauthentication adapters receive neither, and their existing tests
  pin their keys.
- **Evidence:** `module.py` passes the limiter to `ConfigurableAuthn` alone.
- **Class:** `spec-gap`: P2 wraps those adapters and is the test's home.
- **Proposed row:** none.

## D-499 — A list that adds up to every address is refused, not only `/0`

- **Touches:** row 3 (`LOCKED`), "a list trusting every peer is refused". This implements it.
- **Built:** `TrustedProxies.parse` collapses the networks of each family and raises
  `source_trust_all_refused` when they cover every IPv4 or every IPv6 address, so
  `["0.0.0.0/1", "128.0.0.0/1"]` and `["::ffff:0.0.0.0/96"]` are refused as `0.0.0.0/0` is. The
  first build refused a single `/0` entry only.
- **Evidence:** `test_client_address.py::TestTrust::test_trusting_every_peer_is_refused`, whose
  three new cases failed before the change.
- **Class:** `discovery`, from an independent review.
- **Proposed row:** none; row 3 says it.

## D-500 — An IPv4-mapped `trusted_proxies` entry is read as its IPv4 network

- **Touches:** rows 3 and 6.
- **Built:** a peer `::ffff:10.0.0.5` is unmapped before the trust test, so an entry written in
  that form, as a dual-stack socket's logs show it, never matched: every client got the proxy's
  address, with no warning. `parse` now reads an entry inside `::ffff:0:0/96` as its IPv4 network.
- **Evidence:** `TestTrust::test_a_mapped_proxy_entry_trusts_the_proxy` (`::ffff:10.0.0.0/104` and
  `::ffff:10.0.0.5`), which failed before the change.
- **Class:** `discovery`, from an independent review.
- **Proposed row:** none.

## D-501 — A given-back attempt leaves no entry in the in-process store

- **Touches:** §9's in-process ceiling and row 15.
- **Built:** the private counter's `decr` deletes an entry it brings to zero. An attempt that is
  given back, a success or a refusal by a locked backstop, then holds no LRU slot, so a client
  rotating through fresh sources cannot evict the sources that failed without failing checks
  itself. §9's ceiling then counts failed checks, not attempts.
- **Evidence:** `test_authn_source_limit.py::TestSources::test_given_back_attempts_hold_no_slot_in_the_in_process_store`
  failed before the change.
- **Class:** `discovery`, from an independent review.
- **Proposed row:** none.

## D-502 — A familiar mark holds the instant it lapses

- **Touches:** row 22's `familiar_for`.
- **Built:** `mark_familiar` stores the instant the mark lapses, in epoch seconds, and
  `is_familiar` compares it with the clock. A counter that cannot expire keys, such as a Postgres
  counter table without `expires_at`, gets the mark without a `ttl`, so a mark that only counted
  as present would have kept its pair familiar forever. The `ttl` now only reclaims storage.
- **Evidence:** `test_authn_source_limit.py::TestPairKeys::test_familiarity_lapses_on_a_counter_that_cannot_expire_keys`
  failed before the change.
- **Class:** `discovery`, from a review of the PR.
- **Proposed row:** none.

## D-503 — A module with only a source limit registers the limiter

- **Touches:** §5.6, `SourceLimitDepKey` for apps.
- **Built:** `AuthnDepsModule(source_limit=...)` with no authn route used to return an empty
  registration before reaching the limiter. It now registers `SourceLimitDepKey` alone, so an app
  that limits only its own checks, such as a key unlock, can resolve it.
- **Evidence:** `test_source_limit_wiring.py::test_a_module_with_only_a_source_limit_registers_the_limiter`
  failed before the change.
- **Class:** `discovery`, from a review of the PR.
- **Proposed row:** none.

## D-562 — A refused attempt keeps its unit

- **Touches:** row 2 (`LOCKED`): "gives it back ... on a refusal (its own or the lockout's)"; §5.2
  "A success, a refusal ... give it back"; §5.3's round trips ("a refusal costs two writes").
- **Built:** `SourceLimiter.attempt` no longer returns the unit of an attempt it refuses: the
  refusal counts against the window like a failure. A lockout refusal, a success, an
  infrastructure error and a cancellation still give the unit back. Before, a refused attempt's
  return could still be in flight on a shared counter when an operator's `forget` cleared the
  source, land on the new count, and free a failed attempt there; a flood of refused attempts
  at that moment freed one per pending return, without limit. Now only checks in flight return
  anything, and at most `threshold` are in flight. The cost: a burst past the limit, honest or
  not, uses the rest of the window's budget, so the source stays refused until the window ends
  even if its checks in flight succeed. A refusal costs one write.
- **Evidence:** `tests/unit/test_forze/application/integrations/test_authn_source_limit.py::TestReservation::test_a_refusal_returning_nothing_cannot_undo_a_failure_after_a_reset`
  (the refusal sends no `decr`; a failure after `forget` still refuses the next attempt),
  `test_a_source_over_its_limit_is_refused_until_the_window_ends` (the count holds the refusal),
  `test_fifty_concurrent_wrong_passwords_reach_the_verifier_five_times` (50 units kept, both
  counters); all failed before the change.
- **Class:** `drift`, from a review of the PR: row 2 is `LOCKED`, and a reviewer showed that a
  refusal's give-back lets a reset admit failures without bound. The maintainer chose this
  option on 2026-12-04 over documenting the race or versioning each source's count (one more
  counter round trip a check).
- **Proposed row:** supersedes row 2's refusal clause, `LOCKED` — a check reserves its failure
  before it runs and gives it back on success, on the lockout's refusal, on a non-credential
  error and on cancellation; an attempt the source limit refuses keeps its unit. Settled by the
  maintainer, 2026-12-04.

## D-580 — A password checked outside a login counts on the login backstop

- **Touches:** §5.7 ("Second factors are untouched"; "a password after a passkey pairs and
  backstops the account's login keys"), row 22 (`OPEN`, the same clause), row 23 (first-factor
  keys pair; "without `source_limit`, or without an address, the keys are today's"), row 21
  (P2 consults the limiter in the MFA, reauthentication and password-change checks; unchanged
  here), row 1 (`LOCKED`, kept).
- **Built:** with `lockout` and `source_limit` set and a client address, every password check
  outside a login that shared the bare login keys with the login before this PR now checks and
  counts on `backstop_lockout_key` of each login the account accepts, under `login_backstop`,
  and a pass never resets them. That covers the current-password check of a password change,
  the password re-check of reauthentication, and a `password` second factor after a passkey.
  No familiar-pair skip applies, and none of them reserves anything from the limiter. The
  principal key, the ticket's key and every other factor are unchanged. Before, a login with an
  address counted only on its pair and the backstop while these checks still counted on the
  bare keys, so a session holder (or a passkey holder at the second factor) had extra password
  guesses per window beyond the backstop: the bare key's threshold for a password change, the
  principal key's for a re-check. Without an address or without `source_limit`, each check
  counts on the bare keys as before. The key choice lives in one helper,
  `login_backstops(lockout, limit, client_address, digests)`, exported from
  `forze.application.integrations.authn`; it reads the address only when there is something to
  backstop. `PasswordLifecycleAdapter`, `ReauthenticationAdapter`, `MfaAdapter`,
  `MockPasswordLifecyclePort` and `MockReauthenticationPort` gain `source_limit` and
  `client_address`; every factory passes the module's one limiter and the address reader the
  login uses. The mock has no MFA port. The once-per-process no-address warning now says the
  check runs as without a source limit, not only a login. Docs: the adapters' docstrings,
  `AuthnDepsModule.source_limit` and `reauthentication`, `integrations/authn.md` (Lockout for
  reauthentication, Lockout for MFA, Which logins to name, Limits per source), `identity.md`
  (Lockout).
- **Evidence:** `tests/unit/test_forze_identity/authn/test_source_limit_wiring.py`. Password
  change and reauthentication run on the identity plane and the mock; the MFA tests run on the
  identity plane. For each check: `test_failed_logins_from_many_sources_lock_…` and
  `test_wrong_…_count_toward_the_login_backstop` failed before the change (on both planes where
  the mock has the check); `test_a_passed_…_never_resets_the_backstop` and
  `test_without_an_address_…_counts_as_before` (the same counter keys and values as with
  `lockout` alone) pin the rest, and
  `test_a_failing_knowledge_factor_counts_toward_the_login_backstop` pins the path where a
  knowledge factor that errors is counted as a wrong password. Sabotage, 28 distinct breaks in all,
  each failed at least one test: in each adapter (bare keys; a backstop reset on a pass; the
  address ignored; a failure, or for re-checks a knowledge error, not counted on the backstop;
  the backstop not checked), in the helper, and in each factory (no address reader). The
  knowledge-error test was added after the first sabotage round left that path untested.
- **Class:** `discovery`, from a review of the PR, which flagged the password change; the same
  class was then found in reauthentication and the MFA password factor. The RFC named no keys
  for these checks in P1 and the docs said they counted "as before", which left them on bare
  keys that logins with an address no longer share. The backstop was chosen over having a login
  check the bare keys too, which would bring back the login-wide lock pair keys exist to
  avoid. Row 22 says a password after a passkey "pairs and backstops" the login keys; this
  backstops them and does not pair them, and the ticket still carries the passkey's bare key
  (already noted as P2's to move).
- **Proposed row:** new, `ASSUMED` — with `lockout` and `source_limit` set and a client
  address, a password checked outside a login (the current password of a password change, a
  reauthentication, a `password` second factor) checks and counts on the backstop key of each
  login the account accepts, under `login_backstop`, in place of their bare keys; a pass never
  resets it and no source is familiar there. Principal and ticket keys are unchanged. Without
  an address or without `source_limit`, the bare keys as today (row 1). Consulting the limiter
  itself stays in P2 (row 21).

---

# Unit 60 · RFC 0092 P1 — sealed SQLite documents and counters (#1067)

Branch `feat/sqlite-documents`, PR #1067. §12's P1 in full: the helpers moved into core, the
sealed-file kernel, the documents file and its gateways, the transaction manager, the counters
file and port, the deps module, the conformance legs and waivers, the durability, sealing and
lock tests, the format-1 fixture and the payload gate, and the docs and the example. Row 18 was
`OPEN` and is settled here; row 24 stays open. No `LOCKED` row was departed from. An independent
review found a cancellation during `BEGIN` that left the connection in a transaction, a second
client in the same process that dropped the first one's file lock, and writes that outlived their
transaction; D-513 to D-515 record the fixes. A review of the PR and a second independent
review found six more, recorded in D-517 to D-522, and D-557 records one more from a later
review. A further review of the PR found nine, among them counters in an idle spec that were never
reclaimed and unique-index keys that confused a serialized value with stored bytes; D-563 to D-569
record the fixes. A later review of the PR found seven: a close-out row that named one refusal
code for an I/O failure too, corrected in place, and six recorded in D-591 to D-596, among them
another task's write undone with a savepoint it did not own and unique values compared in a form
other than the stored one.

**Drift count: 0.** Thirty-two entries, D-504 to D-515, D-517 to D-522, D-557, D-563 to D-569
and D-591 to D-596: twenty-five `discovery`, six `spec-gap`, one `irreducible`.

## D-504 — A document row's `ref` is a keyed, reversible token of its id (AES-SIV), not an HMAC

- **Touches:** row 7 (`ASSUMED`), so that row 2 (`LOCKED`) can be built as written; §5.2's `ref` column.
- **Built:** a document row's `ref` is AES-SIV over the id's 16 bytes, under the documents file's
  32-byte token key, with the spec name as associated data: deterministic (a `get` computes it),
  32 bytes as §5.2 says, and reversible only with the key. A scan recovers each row's id from its
  `ref`, then opens the row under the AAD row 2 locks, `forze/sqlite/v1/{file}/doc/{spec}/{id}`.
  Counters keep HMAC-SHA256 refs as row 7 says: their AAD names the ref, not the suffix.
- **Evidence:** every scan path (the parity suites, the identity scenarios) opens rows it found by
  scanning; `test_a_blob_copied_to_another_ref_spec_or_file_does_not_open` pins the binding;
  `test_no_identifier_of_a_stored_row_appears_in_the_files` pins that no uuid is in clear.
- **Class:** spec-gap: an HMAC is one-way, so a scan, which does not know a row's id before it
  opens the row, cannot form row 2's AAD. Rows 2, 6 and 7 cannot all hold as written; row 7 is the
  `ASSUMED` one, and its stated reasons (no uuid7 in clear, key never changes) still hold.
- **Proposed row:** 7 `ASSUMED`: "Document refs are AES-SIV tokens of the id under a per-file key
  (the spec as associated data), reversible by the key holder so a scan can open each row under
  its id; counter refs are HMAC-SHA256 tokens of the suffix. The key never changes, so re-sealing
  keeps every ref." (Alternative for the maintainer: change row 2's document AAD to name the ref,
  and keep HMAC; the format is unreleased, so either is cheap now.)

## D-505 — The payload is JSON that keeps the stored types, not plain JSON

- **Touches:** §5.3 "Payload" (no decision row).
- **Built:** the sealed payload is the codec's persistence mapping as compact JSON in which UUIDs,
  datetimes, dates, times, timedeltas, Decimals, bytes, sets and tuples are tagged, and an enum is
  stored as its value (as a column would hold it). Opening a row gives back the mapping the mock
  would hold, without running any model validator.
- **Evidence:** the query-DSL corpus and cursor parity legs (typed comparisons over UUID, datetime,
  Decimal fields); the unbounded-scan leg's rewritten-key checks (sorting must read stored values,
  not what a read validator makes of them); `test_payload_round_trips_every_stored_type`.
- **Class:** discovery: plain JSON turns UUIDs, datetimes and Decimals into strings the shared
  evaluator cannot compare with typed operands, and re-validating through a model would sort on
  what a validator rewrote, which the unbounded-scan parity battery refuses.
- **Proposed row:** none (a §5.3 wording change: "compact JSON that keeps each stored value's type").

## D-506 — `update_matching` is refused at call time

- **Touches:** row 21 (`ASSUMED`), §5.12.
- **Built:** `SqliteWriteGateway.update_matching` raises `precondition`, code
  `core.document.update_matching_unsupported`, the code and kind Firestore already uses. No
  identity kit calls it (§3's inventory lists none), and a filter-driven bulk patch with no
  per-row revision check adds a write path the scan model would have to keep exact.
- **Evidence:** `test_sqlite_documents.py::test_aggregates_and_update_matching_are_refused`.
- **Class:** spec-gap: §5.12 lists the refusals and omits this one.
- **Proposed row:** 21 `ASSUMED`: append "and `update_matching` at call time
  (`core.document.update_matching_unsupported`, as on Firestore)".

## D-507 — A spec declaring a storage guarantee is refused as `precondition`, at resolve

- **Touches:** row 21 (`ASSUMED`), §5.12 ("each at port build, with `configuration`").
- **Built:** nothing of the store's own. The framework's storage-guarantee check refuses the
  port when it resolves, with `precondition`, code `…guarantee_unsupported`, because the store
  declares no guarantee. The store adds no second check of its own.
- **Evidence:** `test_sqlite_documents.py::test_a_storage_guarantee_is_refused` asserts the
  code suffix.
- **Class:** spec-gap: the RFC assumed the store would raise this refusal; the framework already
  does, with another kind.
- **Proposed row:** 21: "Refused at port build: history and field encryption (`configuration`);
  storage guarantees by the framework's guarantee check (`precondition`)".

## D-508 — A spec's read cache is honoured and sealed by the keyring, deployment-wide

- **Touches:** §5.12 (silent on caches); row 20.
- **Built:** a spec that declares a cache gets the usual `DocumentCache`, its values sealed by
  the keyring with `tenant=None` as every route is deployment-wide. Identity specs declare
  none, so nothing in the identity plane changes.
- **Evidence:** the `owned_reads` leg runs uncached and cached
  (`test_sqlite_conformance.py::test_owned_reads_battery[cached-*]`).
- **Class:** discovery: the owned-reads battery has a cached leg, and refusing a cache would
  have cost the plane its cached half for no reason.
- **Proposed row:** none (a §5.12 sentence: "a declared read cache is honoured, sealed").

## D-509 — The deps module lives in `forze_sqlite.execution.deps`

- **Touches:** §5.11 (module location unstated); row 22.
- **Built:** `execution/module.py` moved to `execution/deps/module.py` with a package
  `__init__`, re-exported from `forze_sqlite.execution` and `forze_sqlite` as before.
- **Evidence:** before the move, `just conformance-check` passed with no SQLite leg for the
  document, counter or tx planes: its provider census only walks `{package}.execution.deps.*`,
  so it never saw SQLite register those keys. After it, the census derived SQLite for six
  planes and failed until the legs and waivers existed; it now passes (28 planes, 80 legs).
- **Class:** discovery.
- **Proposed row:** none. (Outside the phase: any package keeping its deps module elsewhere is
  invisible to the ratchet; the series plane's SQLite leg was declared by hand.)

## D-510 — The format fixture is committed as SQL text, with the fields manifest beside it

- **Touches:** row 18 (`OPEN`), §5.10's "committed fixture file per format".
- **Built:** `tests/support/sqlite_formats/`: `format-1.state.sql` and
  `format-1.state.counters.sql` (`iterdump()` plus `PRAGMA user_version`), one row of each of
  the 28 framework document specs `framework_document_specs()` catalogues and one lockout
  counter, sealed under the test master key; `format-1.fields.json`, each spec's stored fields
  and types, nested model fields as `outer.inner`; `DECODES_AS_IS`, empty. The gate fails on a
  changed or added field unless listed, a listed field must have a default, and every
  framework spec must be pinned. The fixture test restores both files, opens them and reads
  every row and the counter back.
- **Evidence:** `test_sqlite_formats.py` (31 tests). Sabotage: a required field and a
  defaulted field added to `TotpCredential` each fail the gate; the required one also fails the
  fixture read.
- **Class:** discovery: the `forbid-binary` pre-commit hook refuses a `.db` file, so the fixture
  is the SQL that rebuilds it.
- **Proposed row:** 18 `ASSUMED`: "A JSON manifest of stored field names and types per framework
  spec per format, beside a committed SQL fixture per format; an explicit decodes-as-is list
  admits a field added with a default."

## D-511 — Rows open on the event loop

- **Touches:** row 24 (`OPEN`).
- **Built:** the lean: decrypt, decode and filter run on the event loop; only SQL runs on the
  client's worker thread. Nothing was measured in this phase.
- **Evidence:** none beyond the identity scenarios passing.
- **Class:** irreducible: settling it needs the measurement row 24 names.
- **Proposed row:** 24 stays `OPEN`, or `ASSUMED` "on the event loop until a measured stall".

## D-512 — The read-only flag reaches the file only through the manager

- **Touches:** row 11 (`ASSUMED`).
- **Built:** `SqliteTxManager.transaction(read_only=True)` runs the root under
  `PRAGMA query_only`, and a write inside it is refused (`sqlite_read_only`). The manager does
  not declare the `ReadOnlyAware` protocol, so whether the framework passes `read_only` depends
  on the caller.
- **Evidence:** `test_sqlite_sealed_kernel.py::test_a_read_only_root_refuses_a_write_and_the_next_root_writes`.
- **Class:** discovery.
- **Proposed row:** none; a P2 note if read-only scopes are wanted through `tx_ctx`.
- **Corrected after review:** the evidence above was vacuous; see "A read-only root begins
  deferred" below.

## D-513 — A second client in the same process is refused before it touches the file

- **Touches:** row 14 (`ASSUMED`), §5.9 "One process".
- **Built:** `open_private_database` keeps a per-process set of the store paths it has open, and
  refuses a second opening with `unavailable`, code `sqlite_store_busy`, before it opens any
  descriptor of the file; `close_private_database` closes the connection and frees the path.
  The documents, counters and series files all open and close through it.
- **Evidence:** `test_a_refused_second_client_leaves_the_first_ones_lock_in_place` (a second
  client is refused twice, then another process still finds the file busy; it found it free
  before the fix). Review proof `review-0092-posix-lock.py`: closing any descriptor of a file
  drops every POSIX lock the process holds on it, which the open path did on each attempt.
- **Class:** discovery: row 14 names a second process; a second client in the same process
  silently released the first one's exclusive lock, so another process could write the file.
- **Proposed row:** 14: "One connection per file: `locking_mode=EXCLUSIVE`, taken at open. A
  second process, or a second client in the same process, is refused with `sqlite_store_busy`."

## D-514 — Writes inside one transaction come from one task at a time, and end with it

- **Touches:** row 11 (`ASSUMED`), §5.6 "Nesting".
- **Built:** a statement of a transaction that has ended is refused on the worker thread
  (`precondition`, `sqlite_transaction_ended`); a savepoint another task left open is undone
  before the commit, so a call caught midway keeps nothing; a task midway through a write of an
  ended transaction cannot open a root of its own. A second task writing while another task's
  write is open in the same transaction is refused (`precondition`,
  `sqlite_transaction_concurrent_write`), instead of interleaving savepoints. A call a task
  starts after its transaction ended still waits for the lock like any other. The root is now
  owned before `BEGIN` is sent, so a cancel landing while it runs rolls it back.
- **Evidence:** `test_concurrent_writes_in_one_transaction_leave_nothing_when_it_fails` (both
  orders, then a restart), `test_a_call_caught_midway_by_the_end_of_its_transaction_is_refused`,
  `test_a_second_task_writing_inside_one_transaction_is_refused`,
  `test_a_task_midway_when_its_transaction_ends_cannot_open_a_root_of_its_own`,
  `test_a_cancel_landing_while_begin_runs_leaves_the_file_usable[root|read_only_root]`. A
  sabotage pass removed each guard in turn; every one fails a test.
- **Class:** discovery: tasks gathered inside a scope inherit its transaction, and their
  savepoints interleaved; 19 rows of a rolled-back transaction reached the file durably.
- **Proposed row:** 11: append "A transaction's writes come from one task at a time (a second
  writer is refused, `sqlite_transaction_concurrent_write`); a call still running when its
  transaction ends is refused (`sqlite_transaction_ended`) and keeps nothing."

## D-515 — A read-only root begins deferred

- **Touches:** row 11 (`ASSUMED`): "The root is `BEGIN IMMEDIATE` … a read-only root runs under
  `query_only`."
- **Built:** a read-only root sets `query_only` and sends a plain `BEGIN`; a writing root sends
  `BEGIN IMMEDIATE` as before. The connection already holds the file's exclusive lock, so the
  deferred form takes nothing away.
- **Evidence:** `query_only` refuses `BEGIN IMMEDIATE` itself (it asks for the write lock), so
  before this every read-only root failed at `BEGIN` with `sqlite_read_only`; the old test
  passed on that refusal. `test_a_read_only_root_refuses_a_write_and_the_next_root_writes` now
  reads inside the root before the refused write.
- **Class:** spec-gap: row 11's two clauses cannot both hold as written.
- **Proposed row:** 11: "The root is `BEGIN IMMEDIATE` (a read-only root, under `query_only`,
  a deferred `BEGIN`)".

## D-517 — A store name too long for its counters file is refused when the module is built

- **Touches:** §5.9, the store's file names.
- **Built:** `SqliteDepsModule` checks `<store>.counters` as a file name when it is built, so a
  store name of 120 to 128 characters, safe itself, is refused there (`sqlite_store_name_unsafe`)
  instead of when a counter route resolves.
- **Evidence:** `test_sqlite_documents.py::test_a_store_name_too_long_for_its_counters_file_is_refused`
  failed before the change.
- **Class:** `discovery`, from a review of the PR.
- **Proposed row:** none.

## D-518 — Equal mappings hold one unique value whatever their key order

- **Touches:** row 11's unique-index check, §5.5.
- **Built:** an unhashable index value is encoded with every mapping's keys sorted
  (`encode_payload(..., sort_keys=True)`), so two equal mappings written in another key order
  hold one unique value and the second row is refused. The row payload is unchanged.
- **Evidence:** `test_sqlite_documents.py::test_equal_mappings_in_another_key_order_hold_one_unique_value`
  failed before the change.
- **Class:** `discovery`, from a review of the PR.
- **Proposed row:** none.

## D-519 — A store file is known by its device and inode, not its path

- **Touches:** row 14 (`ASSUMED`); D-513.
- **Built:** the open-file registry keys on `(st_dev, st_ino)`. An `lstat` before any
  descriptor opens refuses a file this process has open under any name (a hard link, a bind
  mount); a file that does not exist yet cannot be open, and the registry lock is held through
  the open so no other opening runs between check and registration. `close_private_database`
  takes the connection and frees the entry it was registered under, so a `chdir` or a moved
  symlink between open and close no longer frees another client's entry.
- **Evidence:** `test_a_second_client_through_a_hard_link_is_refused_and_the_lock_holds`,
  `test_closing_a_client_frees_its_own_file_whatever_the_directory_is_by_then` (both red before:
  the other process took the first client's file; the relative client's entry leaked).
- **Class:** `discovery`, from a second independent review.
- **Proposed row:** 14 as D-513 proposes, with "under any name" added.

## D-520 — A transaction SQLite rolled back on its own ends there

- **Touches:** row 11 (`ASSUMED`); row 13 (durability).
- **Built:** when a failed statement leaves the connection outside the transaction it ran in
  (SQLite rolls the whole transaction back on a full disk, among other errors), the transaction
  is marked ended and its savepoints dropped. The real error is raised (`sqlite_store_failed`,
  "database or disk is full"), not the failed savepoint undo; every later statement and the
  commit are refused (`sqlite_transaction_ended`), so nothing the caller writes next is
  autocommitted past the root's rollback.
- **Evidence:** `test_a_transaction_sqlite_rolled_back_on_its_own_refuses_what_follows`
  (`max_page_count` stands in for the full disk; red before: `no such savepoint: forze_1`).
- **Class:** `discovery`, from a second independent review.
- **Proposed row:** 11: append "A transaction SQLite rolls back on its own (a full disk) ends
  there: the error is raised, and later statements and the commit are refused."

## D-521 — A savepoint whose caller is cancelled after its body still releases

- **Touches:** row 11 (`ASSUMED`), §5.6 "Nesting".
- **Built:** the savepoint RELEASE is shielded, as the undo and the root's COMMIT are: a
  scope whose body finished keeps its writes even when its caller is cancelled while the
  RELEASE waits for the worker.
- **Evidence:** `test_a_savepoint_whose_caller_is_cancelled_after_its_body_still_releases` (red
  before: the commit rolled back to the open savepoint and returned normally, losing the root's
  later write).
- **Class:** `discovery`, from a second independent review.
- **Proposed row:** none.

## D-522 — The key probe is a file-level call; a scope finalized in another context exits cleanly

- **Touches:** row 15 (`ASSUMED`); row 11's ownership clause.
- **Built:** the probe reads (and, for a new file, creates) outside the caller's transaction,
  so a task that outlived its transaction is not refused when the keys were locked and
  unlocked in between. A scope abandoned and closed by the loop's async generator finalizer
  no longer raises `ValueError` resetting its context variable in a context that is not its
  own; the rollback already ran.
- **Evidence:** `test_a_task_outliving_its_transaction_probes_the_keys_like_any_other_call`,
  `test_a_scope_finalized_in_another_context_leaves_the_file_usable` (both red before; the
  second reproduced the reviewer's unproven note).
- **Class:** `discovery`, from a second independent review.
- **Proposed row:** none.
- **Not fixed, kernel-only:** a root opened on a brand-new file before its first probe makes
  the probe's create fail ("cannot start a transaction within a transaction"). The
  transaction manager probes before it opens a root, so no wired path reaches it.

## D-557 — The transaction manager says when its root is read-only

- **Touches:** row 11 (`ASSUMED`), §5.6; the RFC does not name `ReadOnlyAware`.
- **Built:** `SqliteTxManager.read_only_enforced()` answers `True` while the root open on this
  task began read-only, under `query_only`, which refuses every write to the file whichever port
  sends it; a nested scope takes its root's answer. Without it the kernel treated a read-only
  root's commit as a commit point, so a cancellation there was reported `commit_ambiguous`
  instead of retryable. Counters live in another file and were never part of the transaction.
- **Evidence:** `tests/unit/test_forze_sqlite/test_sqlite_documents.py::test_the_manager_reports_only_a_read_only_root_as_enforced`
  (red before: the manager was not `ReadOnlyAware`; red again with the answer inverted).
- **Class:** `spec-gap`, from a review of the PR.
- **Proposed row:** none.

## D-563 — Lapsed counters of every spec go by a documented purge, beside the per-write sweep

- **Touches:** the counter contract's expiry capability ("reclaimed natively, or by a documented
  purge"); §5 counters file.
- **Built:** `SqliteCounter.purge_expired() -> int` deletes the lapsed counters of every spec in
  `<store>.counters.db`, found by the clear `expires_at` against one cutoff taken at the start, in
  batches of `SWEEP_BATCH` (100), each batch its own transaction so other calls interleave. It
  probes the keys first, so locked keys refuse it like every other counter call. Reached as
  Postgres's is, on the counter admin port (`ctx.counter.admin(spec)`, through the wrappers).
  Documented in the SQLite page and the stores reference's reclaim table. The per-write sweep of
  the written spec stays. No lifecycle step: the app schedules the call.
- **Evidence:** `test_a_purge_deletes_the_lapsed_counters_of_every_spec` (more than one batch, a
  spec never written again, live and ttl-less rows kept); `test_locked_keys_refuse_counter_calls`.
  Sabotage: one batch only, ignoring the expiry, skipping the key probe, all killed.
- **Class:** `spec-gap`, from a review of the PR: the port reported `expiry=True`, but a spec that stops being written kept its
  lapsed rows forever, so the capability's reclaim half did not hold.
- **Proposed row:** none. If a scheduled step is wanted, it is a small follow-up mirroring
  `postgres_counter_purge_lifecycle_step` (one store-wide purge per tick, no tenants).

## D-564 — A stored counter deadline rounds up to the millisecond; reads stay floored

- **Touches:** the counters file's `expires_at INTEGER` (milliseconds); format 1 unchanged.
- **Built:** a new deadline is stored as the ceiling of `now + ttl` in milliseconds; reads, listing
  and both sweeps compare against the floor of now. A positive ttl therefore never stores a
  deadline at or before the write's own millisecond.
- **Evidence:** `test_a_sub_millisecond_ttl_outlives_the_write_that_sets_it` (frozen clock on an
  exact millisecond, `ttl=timedelta(microseconds=1)`: alive within that millisecond, lapsed one
  millisecond on). The format fixture and payload gate are unchanged and green.
- **Class:** `discovery`, from a review of the PR: flooring both sides let the write's own sweep delete the counter it had just
  created.
- **Proposed row:** none.

## D-565 — A counter step is checked against the int64 range before the write

- **Touches:** the counter bounds contract (`validate_counter_value`, "the `by` of an allocation").
- **Built:** `incr`, `incr_batch` and `decr` check the signed step itself (so `decr` checks `-by`)
  with `validate_counter_value`, before any transaction; the result check stays.
- **Evidence:** `test_a_step_outside_the_range_is_refused_even_when_the_sum_is_inside` (stored -1;
  `incr(by=MAX+1)`, `incr_batch(size=MAX+1)`, `decr(by=MIN)`: each refused with
  `counter_value_out_of_range`, the stored value unchanged).
- **Class:** `discovery`, from a review of the PR. None of the Postgres, Redis or mock adapters checks the step up front; the
  mock checks only the sum and so accepts the same input. Reported, not changed here.
- **Proposed row:** none.

## D-566 — Unhashable unique-key members are tagged, and compared in one canonical order

- **Touches:** unique `required_indexes` on the SQLite store; the payload encoder's comparison mode.
- **Built:** each member of a unique key that does not hash is keyed as `(sentinel, canonical
  bytes)`, so it never equals a stored `bytes` value; hashable members (an aware instant's key
  included) stay as they are. The comparison encoding (`encode_payload(sort_keys=True)`, used only
  for these keys) also orders set and frozenset members and the pairs of non-string-keyed mappings.
  The stored encoding is unchanged.
- **Evidence:** `test_an_unhashable_value_never_takes_the_unique_value_of_a_stored_one`,
  `test_equal_unhashable_values_in_another_order_hold_one_unique_value` (colliding set members, so
  the order is really insertion order), `test_a_unique_index_over_an_instant_and_an_unhashable_value_keys_both`
  (the old whole-key serialization crashed on the instant key's sentinel).
- **Class:** `discovery`, from a review of the PR: serializing the whole key made a list and some literal bytes one value,
  left equal unordered values two, and could not serialize an instant's key.
- **Proposed row:** none.

## D-567 — A touch or an update lands on the row as stored, not as decoded

- **Touches:** document writes on the SQLite store (`touch`, `update`, `update_many`, `touch_many`).
- **Built:** the changed fields (with the new revision) are merged onto the stored mapping, so every
  other field stays exactly as stored, as Postgres writes only the changed columns. The coordinator
  named touch; the merge site is shared, so update gets the same rule.
- **Evidence:** `test_a_touch_or_an_update_leaves_the_fields_it_does_not_change_as_stored` (a
  domain model that lowercases on read; stored "A" stays "A" through a touch and an update, neither
  refused over the unique index). Sabotage of each leg separately, both killed.
- **Class:** `discovery`, from a review of the PR: re-encoding the decoded model rewrote normalized fields and could trip a
  unique index the write did not touch.
- **Proposed row:** none.

## D-568 — A kernel call outside any transaction waits for the file's lock

- **Touches:** `SealedFile.run`.
- **Built:** with no transaction in the task's context, `run()` waits for the file's lock, as
  `fetch()` does, so it never runs inside another task's open root on the shared connection.
  Chosen over refusing because the kernel tests call it unscoped; every adapter call already runs
  inside a transaction, and a stale transaction is still refused (`sqlite_transaction_ended`).
- **Evidence:** `test_a_call_outside_any_transaction_waits_for_another_tasks` (the loose write
  waits, then survives the holder's rollback).
- **Class:** `discovery`, from a review of the PR.
- **Proposed row:** none.

## D-569 — A format-1 store missing its metadata table is unopenable, not a store failure

- **Touches:** the store-format read (`sqlite_store_unopenable` versus `sqlite_store_failed`).
- **Built:** the `forze_store` columns are checked before the token is read; a missing table or
  `value` column is refused untouched as "it holds no token key", like a missing row. I/O failures
  stay `sqlite_store_failed`.
- **Evidence:** `test_a_file_with_no_token_key_is_refused_untouched` (no row, no table, no column);
  `test_a_store_path_that_is_a_directory_is_a_store_failure` keeps the I/O case distinct.
- **Class:** `discovery`, from a review of the PR.
- **Proposed row:** none.

## D-591 — A counter holds an integer, never a bool

- **Touches:** the counters file's payload; the counter bounds contract (`validate_counter_value`).
- **Built:** a write whose value would be a bool (`reset(True)`, or `incr(by=True)` and
  `incr_batch(size=True)` creating the counter) is refused with `precondition` inside its
  transaction, so nothing is stored. A stored JSON `true` fails the read as `sqlite_row_unreadable`
  ("its payload is malformed"). An `incr(by=True)` on a live counter stores the integer sum.
- **Evidence:** `test_a_boolean_is_never_stored_as_a_counter_value[reset|incr|incr_batch]`,
  `test_a_counter_that_does_not_open_fails_the_call_and_names_why[a boolean value]` (all red
  before). Sabotage of each guard, both killed.
- **Class:** `discovery`, from a review of the PR: a bool passes the range check and `isinstance(…,
  int)`. The shared `validate_counter_value` and the mock accept a bool too. Reported, not changed
  here.
- **Proposed row:** none.

## D-592 — A counter listing reads the clock once it holds the file

- **Touches:** `SqliteCounter.list_counters`.
- **Built:** the expiry cutoff is read inside the query, after the file's lock is taken, not
  before the wait for it. A purge still takes its one cutoff at the start: a counter it misses
  already reads as absent.
- **Evidence:** `test_a_counter_lapsing_while_the_listing_waits_for_the_file_is_not_listed` (red
  before: the counter that lapsed during the wait was listed). Sabotage, the pre-lock time in the
  query, killed.
- **Class:** `discovery`, from a review of the PR.
- **Proposed row:** none.

## D-593 — A written unique value is compared in its stored form

- **Touches:** unique `required_indexes` on the SQLite store, §5.5.
- **Built:** the unique check runs the written rows through the payload encoding first, so they
  hold what a row read back holds: a plain `Enum` member's value, an address's text, any value
  kept in its JSON form. Before, the pending member never equalled the stored value, and a second
  row took a unique value already stored. `StrEnum` and `IntEnum` members already compared equal.
- **Evidence:** `test_a_value_stored_in_another_form_still_holds_its_unique_value[shade|address]`
  (both red before). Sabotage killed.
- **Class:** `discovery`, from a review of the PR. The class covers every type the encoder turns
  into another form, not only enums.
- **Proposed row:** none.

## D-594 — A payload tag's value must have the shape the encoder writes

- **Touches:** §5.3 "Payload"; D-505.
- **Built:** each tag's value is checked against the JSON type the encoder writes for it before
  it decodes: a string for `u`, `dt`, `d`, `t`, `n`, `b`; a list for `fs`, `s`, `tp`; an object
  for `o`; a list of two-item lists for `m`; three integers for `td`. A string under a tuple, set
  or mapping tag, or a number under `n`, is refused (`sqlite_row_unreadable`) instead of decoding
  as its characters or as a Decimal. Empty containers still decode.
- **Evidence:** eight new cases in `test_a_payload_it_did_not_write_is_refused` (all red before);
  `test_an_empty_container_tag_still_decodes`. Sabotage of the type check and of the `td` and `m`
  checks, each killed.
- **Class:** `discovery`, from a review of the PR, which named the tuple tag.
- **Proposed row:** none.

## D-595 — An escaped mapping is plain data in the comparison encoding

- **Touches:** the comparison encoding of unique keys (D-566).
- **Built:** under the `o` tag, which escapes a stored mapping whose only key is `"$"`, the
  values are canonicalized as data, never read as a tag. `{"$": ["s", [2, 1]]}` and
  `{"$": ["s", [1, 2]]}` are now two unique values, and `{"$": 5}`, `{"$": None}`, `{"$": []}` or
  `{"$": {"x": 1}}` in a unique field no longer raise `TypeError`, `IndexError` or `KeyError` out
  of the write. A real set inside the mapping is still ordered.
- **Evidence:** `test_a_mapping_holding_the_tag_key_keeps_its_own_unique_value` (red before).
  Sabotage killed.
- **Class:** `discovery`, from a review of the PR, which named the collision; the crashes are
  the same defect.
- **Proposed row:** none.

## D-596 — Another task's bare write inside an open savepoint is refused

- **Touches:** row 11 (`ASSUMED`); D-514, D-568; `SealedFile.run`.
- **Built:** `run()` refuses a call from a task that does not own the innermost open savepoint
  (`sqlite_transaction_concurrent_write`), the check a nested scope already made. Before, the
  root's statement landed inside a child's savepoint, returned normally, and was undone with it.
  Reads through `fetch()` still run, the shielded RELEASE (a task of its own) skips the check,
  same-task nesting is unchanged, an unscoped call still waits for the lock, and a call of an
  ended transaction is still refused as ended.
- **Evidence:** `test_a_write_from_outside_an_open_savepoint_is_refused` (both directions; red
  before: the root's write returned, and the committed file held none of it). The existing
  nesting, waiting, ended and cancelled-release tests pass unchanged. Sabotage of the check, of
  the read path and of the RELEASE path, each killed.
- **Class:** `discovery`, from a review of the PR. No adapter reached it: every adapter write
  opens a nested scope first, which was already refused.
- **Proposed row:** none.

## Close-out: `LOCKED` rows

- **Row 1, honored.** No contract changed. The sort and keyset helpers moved into
  `forze.application.contracts.querying.internal.ordering` (internal, not a contract), and the
  mock re-imports them; every identity scenario runs on the store unchanged.
- **Row 2, honored.** Each row is one keyring envelope of the whole stored mapping under
  `forze/sqlite/v1/{file}/doc/{spec}/{id}` (counters `…/counter/{spec}/{ref}`); no document
  field is a column. The `ref` encoding that makes this buildable is the row 7 entry above.
- **Row 3, honored.** `<store>.db` holds every document spec and the transaction manager;
  `<store>.counters.db` holds counters on its own connection
  (`test_an_allocation_survives_the_callers_rollback`).
- **Row 4, honored.** The format is `PRAGMA user_version` (1); a new file is created, keyed and
  versioned in one transaction; a higher version is refused (`sqlite_store_newer`) untouched;
  version 0 holding tables is refused, and so is a negative version (`sqlite_store_unopenable`,
  untouched). There are no migrations yet: format 1 is the first.
- **Row 16, honored.** A store whose key or format does not open is refused
  (`sqlite_store_unopenable`) and its bytes are unchanged
  (`test_a_store_sealed_under_a_recreated_key_file_is_refused_untouched`); nothing is renamed or
  set aside. An I/O failure, such as a store path that is a directory, is `sqlite_store_failed`
  instead (D-569, `test_a_store_path_that_is_a_directory_is_a_store_failure`).
- **Row 28, met by its own change.** The purge of expired sessions is #1065 (Unit 58). P1
  should not ship in a release before it merges; until then the docs here say that nothing
  deletes expired sessions.

---

# Unit 64 · RFC 0096 P2 — body caps (#1072)

Branch `feat/edge-body-caps`, PR #1072. §5.4: `max_body` and `body_limits` on the guard's existing
signature, the `Content-Length` refusal, the counting `receive`, the 413 and its
`Connection: close`, and the startup check over `body_limits` templates; the §6 tests,
including the real-uvicorn one, which lives in `tests/integration/test_forze_fastapi/` and
needs no Docker. Row 17 was `OPEN` and is settled here (D-581). Row 10 (`LOCKED`) is met as
written: the `Content-Length` refusal comes before the app is called, and the count holds no
byte. No `LOCKED` row was departed from.

**Drift count: 0.** Four entries, D-581 to D-584, all `spec-gap`.

## D-581 — `LoggingMiddleware` answers a `ClientDisconnect` with nothing and logs it at `info`

- **Touches:** row 17 (`OPEN`), §9's risk that inner logs see the dropped response, and §10.
- **Built:** a `ClientDisconnect` raised anywhere below `LoggingMiddleware`, from a body read or
  from a streaming response whose send failed, is logged once at `info` as
  `Client disconnected`, with the access-log fields. `http.status_code` is the status the app
  already sent, or null when it sent none. Nothing is sent, and the exception is not re-raised,
  so uvicorn logs no unhandled exception either. The line bypasses the access-log sampler, as
  the critical line it replaces did. A route whose body FastAPI reads into its parameters still
  turns the disconnect into a 400, which the guard drops and the access log records, as §9
  says.
- **Evidence:** `test_middleware_logging.py::TestLoggingMiddleware::test_a_client_disconnect_is_logged_as_one_and_answered_with_nothing`
  (before and after a response started) and
  `test_edge_guard.py::TestBodyCapsThroughAnApp::test_a_route_reading_the_stream_sees_a_disconnect_logged_as_such`
  failed before the change. Removing the branch, re-raising, or logging no status each fails
  one.
- **Class:** `spec-gap`: the row fixed the outcome, not the level, the reply, or whether the
  exception travels on.
- **Proposed row:** `ASSUMED` — **`LoggingMiddleware` logs a `ClientDisconnect` from below it
  once at `info` as `Client disconnected`**, with the status already sent or none, sends
  nothing, does not re-raise, and does not sample the line. Supersedes row 17. Awaiting the
  maintainer.

## D-582 — A cut after a started response is logged, and a body refusal logs a byte count

- **Touches:** row 18, §5.6's "each refusal is logged once", and §5.4's third bullet.
- **Built:** the `edge_body_too_large` line carries the declared `Content-Length`, or the bytes
  counted when the body passed the cap (the cap plus the read that passed it). A cut after the
  app started its response is logged the same way, though no 413 can be sent: the line is the
  only record of why that response ended unfinished.
- **Evidence:** `test_a_declared_length_over_the_cap_is_refused_before_the_app_runs`,
  `test_the_cut_is_logged_once_with_the_count` and
  `test_a_response_started_before_the_cut_ends_without_a_413`. Dropping the line after a
  started response, or logging no value for a declared length, each fails one.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-583 — Both 413s carry `Connection: close`

- **Touches:** row 11, which names the header for the 413 the count sends; §5.4's
  "Disconnect" says "the guard's 413".
- **Built:** the refusal of a `Content-Length` over the cap carries `Connection: close` on
  HTTP/1.0 and 1.1 as well. A client that sends no `Expect: 100-continue` uploads at once, and
  uvicorn would read that body to discard it after the refusal on a keep-alive connection.
  Neither 413 carries it on HTTP/2.
- **Evidence:** the `content-length` legs of
  `test_edge_guard_uvicorn.py::test_an_upload_past_the_cap_closes_the_connection_in_bounded_time_and_memory`,
  on h11 and httptools; with the header removed, all four legs fail, the drain taking the
  client past its 64 MiB bound. `test_an_http2_refusal_carries_no_connection_header`.
- **Class:** `spec-gap`.
- **Proposed row:** none; row 11 would read "either 413".

## D-584 — Only one plain decimal `Content-Length` is read

- **Touches:** §5.4, "a `Content-Length` the guard cannot parse is ignored here".
- **Built:** the refusal before the app reads the header only when it appears once and,
  stripped, is ASCII digits. `int()` alone would take a sign or `1_000`, and `str.isdigit()`
  takes `²`. A value with more digits than the interpreter converts is ignored too. Anything
  else is left to the count. A repeated header is ignored, not refused: h11 refuses
  conflicting values before the app runs, and the count caps the body either way.
- **Evidence:** `test_an_unreadable_declared_length_is_left_to_the_count` (`abc`, `1_000`,
  `+101`, `\xb2`, 5,000 nines). Calling `int()` on any single value fails it.
- **Class:** `spec-gap`.
- **Proposed row:** none.

---

# Unit 61 · RFC 0091 — startup schema checks by default (#1068)

Branch `feat/startup-schema-checks`, PR #1068. §12's one PR in full: the core protocols and the
runtime's handling, the Postgres contribution and expectations, the lifecycle module's
`documents`/`specs`, the refusal message, tests and docs. Rows 5 and 8 were `OPEN` and are settled
here; rows 4 and 14 are departed from. No `LOCKED` row was departed from.

**Drift count: 2.** Thirteen entries, D-523 to D-528, D-542 to D-546, D-572 and D-598: seven
`spec-gap`, four `discovery`, two `drift`. An independent review of the PR found nine issues, among them a runtime
that no longer built when its client was opened outside the plan, and a partitioned introspector
whose routes passed the production check unvalidated; D-542 to D-546 record the fixes.

## D-523 — A contributed step orders after the pool through the existing `postgres.client` capability

- **Touches:** row 5 (`OPEN`), §5.1.
- **Built:** the step `PostgresDepsModule` contributes declares `requires=("postgres.client",)`, the
  capability every Postgres pool step already provides (`postgres_lifecycle_step`,
  `routed_postgres_lifecycle_step`) and the hand-built document step already requires. The graph
  builder lets one step provide a capability, so it names the one pool step of the plan whatever
  its id. No new tag, no step-id lookup.
- **Evidence:** `tests/unit/test_forze_postgres/test_startup_schema_checks.py::TestTheFrameworkStep::test_it_validates_the_framework_routes_after_the_pool`; `tests/unit/test_forze/application/execution/test_lifecycle_contributors.py::TestContributedSteps::test_a_contributed_step_joins_the_plan_after_the_step_it_requires`; `tests/integration/test_forze_postgres/test_pg_startup_schema_checks.py::test_the_same_table_with_the_column_boots`. Removing the contributed step from the plan fails the core and integration tests (sabotage sweep, `sabotage-0091.py`).
- **Class:** `spec-gap`: the RFC offered a new `postgres.pool:<client id>` tag without noting that
  `GraphStep.requires`/`provides` already express exactly this.
- **Proposed row:** `ASSUMED` — a contributed Postgres step requires `postgres.client`; a plan with
  no step providing it is refused at runtime construction, as the hand-built step's is today.

## D-524 — The release a framework column arrived in is a table in forze_postgres

- **Touches:** row 8 (`OPEN`), §5.5.
- **Built:** `FRAMEWORK_COLUMNS_SINCE` in `forze_postgres/kernel/catalog/owned/documents.py`,
  beside `DOCUMENT_TABLES_SINCE`, keyed by framework spec name
  (`AuthzResourceName.PRINCIPAL_ROLE_BINDINGS` → `{"scope_tenant_id": "0.25.0"}`).
  `postgres_document_schema_specs` copies the entry onto `PostgresDocumentSchemaSpec.columns_since`
  for a spec catalogued as `FRAMEWORK`, and the missing-column refusal names the release.
- **Evidence:** `tests/unit/test_forze_postgres/test_startup_schema_checks.py::TestTheReleaseAFrameworkColumnArrivedIn` (the table's key and column are pinned to `principal_role_binding_spec`; a framework registration carries the release, an author one does not; the refusal names it) and `tests/integration/test_forze_postgres/test_pg_startup_schema_checks.py::test_a_role_binding_table_without_its_tenant_column_refuses_the_boot`. Dropping the lookup, applying it to author specs, or dropping it from the message each fails a test.
- **Class:** `discovery`: the two options the RFC offered both fail on contact: "on the spec" is
  ruled out by the RFC's own scope (no `DocumentSpec` change), and a table beside the identity specs
  cannot reach forze_postgres (import contract "Nothing imports forze_identity"). A third option,
  an `Annotated` marker on the model field, was rejected: `_validated_fields` in
  `forze/application/contracts/document/specs.py` counts any unknown field metadata as validation,
  which would change how the role-binding model's writes are classified.
- **Proposed row:** `ASSUMED` — the releases are recorded in forze_postgres, keyed by framework spec
  name, beside the document tables' first release.

## D-525 — Steps mark what they check with `covers` only; the expectation is a `WiringFinding`

- **Touches:** row 4 (`ASSUMED`), §5.2.
- **Built:** `LifecycleStep.covers: frozenset[str]` holds the finding targets a step checks
  (`postgres_document:<route>`). A contributor's expectations are `WiringFinding`s, each reported
  unless some plan step covers its target. No `StartupExpectation` type and no `provides` tag.
- **Evidence:** `tests/unit/test_forze/application/execution/test_lifecycle_contributors.py::TestExpectationsNoStepCovers::test_a_covering_step_meets_its_target_and_only_that_one`, `test_an_application_step_meets_them_as_a_contributed_one_does`; `tests/unit/test_forze_postgres/test_startup_schema_checks.py::TestOneArgumentWiring::test_documents_with_specs_validates_the_application_routes`. Ignoring `covers`, or removing it from the validation step, fails them.
- **Class:** `discovery`: `GraphStep.provides` already exists as a capability tuple and the graph
  builder refuses a capability provided by two steps, so the contributed framework step and an
  application's own document step could not both declare `provides={"postgres.document_schema"}`.
  The tag also adds nothing a target does not already say: the target names its kind
  (`postgres_document:`). A finding is what an unmet expectation becomes, so it is the expectation.
- **Proposed row:** `ASSUMED` — deps modules declare expected `WiringFinding`s; steps declare the
  targets they `cover`; an uncovered expectation is reported on the posture channel.

## D-526 — Expectations are computed with the spec registry at construction

- **Touches:** row 14 (`ASSUMED`), §5.1, §5.3.
- **Built:** `LifecycleContributor` has two methods, `lifecycle_steps(specs)` and
  `startup_expectations(specs)`. The deps registry collects the contributing modules at freeze and
  carries them on `FrozenDepsRegistry.lifecycle_contributors`; the runtime calls both at
  construction.
- **Evidence:** `tests/unit/test_forze_postgres/test_startup_schema_checks.py::TestEveryRouteIsExpected` (four rule cases, plus the runtime-level refusal for no registry and for a partitioned introspector); `tests/unit/test_forze/application/execution/test_lifecycle_contributors.py::TestContributedSteps::test_the_frozen_registry_carries_its_contributing_modules`, `test_built_deps_carry_none`. Dropping either rule, or the contributor collection at freeze, fails them.
- **Class:** `spec-gap`: the rule must name the cause (`the runtime has no spec registry`), and only
  the runtime knows whether it has one; values collected at freeze could not say it.
- **Proposed row:** `ASSUMED` — contributors are collected at freeze and carried on
  `FrozenDepsRegistry`; their steps and expectations are computed at construction, given the
  runtime's spec registry.

## D-527 — `check_wiring` sees the startup findings through `ExecutionRuntime.scope_deps`

- **Touches:** nothing in the table covers this (§5.3 says `check_wiring` reports them).
- **Built:** `check_wiring` reads module findings from its context's deps, and a context built
  from modules or from `runtime.deps` knows no lifecycle plan. The runtime now attaches the
  unmet expectations to the registry its scopes resolve from, exposed as
  `ExecutionRuntime.scope_deps` (the inventory guard already lived there). A context resolved from
  it, or one a scope minted (`runtime.get_context`, as facade factories use), carries them. The
  wiring docs now resolve `runtime.scope_deps`.
- **Evidence:** `tests/unit/test_forze/application/execution/test_lifecycle_contributors.py::TestExpectationsNoStepCovers::test_check_wiring_reports_them_from_the_scope_deps`. Not attaching the findings to the scope deps fails it.
- **Class:** `spec-gap`: the RFC did not say how a check that never sees the plan could report
  what the plan leaves uncovered.
- **Proposed row:** `ASSUMED` — the runtime attaches its unmet expectations to the registry its
  scopes resolve from (`scope_deps`); `check_wiring` reports them for a context resolved from it.

## D-528 — `runtime.lifecycle` is the plan with the contributed steps

- **Touches:** nothing in the table covers this.
- **Built:** the constructor still takes `lifecycle=`; the attribute reads the plan with the
  contributed steps merged, so startup, shutdown, the FLEET/SERVERLESS checks and the exit-budget
  log in forze_fastapi all see the step that runs.
- **Evidence:** `tests/unit/test_forze/application/execution/test_lifecycle_contributors.py::TestContributedSteps::test_startup_runs_the_contributed_step` and the `runtime.lifecycle.graph` assertions in the core, unit and integration tests.
- **Class:** `discovery`: the runtime is frozen, and every reader of `runtime.lifecycle` would
  otherwise miss a step that runs.
- **Proposed row:** none.

## D-542 — A contributor sees the plan, and decides which of its checks the plan meets

- **Touches:** rows 2, 4, 12; review findings 1 (no step provides `postgres.client`) and 2 (a
  partitioned introspector behind a step that claims its routes).
- **Built:** `LifecycleContributor.lifecycle_steps(specs, plan)` and
  `startup_expectations(specs, plan)`. The first gets the plan as passed; the second gets the
  plan with every contributed step, and returns only the findings that stand: the runtime no
  longer filters them by `covers`, so a module can refuse to trust a step. `PostgresDepsModule`
  adds no step when no step of the plan provides `postgres.client`; its framework routes then
  carry the rule `not validated at startup: no startup step provides postgres.client`, which
  row 6 handles (logged outside production, refused in it unless exempted). Behind a partitioned
  introspector every route is a finding whatever a step covers, which closes both the
  `documents=` path and a hand-built `schema_specs=` on such a client: the fail-closed option
  for the latter, since `PostgresLifecycleModule` cannot see the partition key without
  `documents=`. With `documents=` on a partitioned module the step also covers nothing, so its
  `covers` stays truthful.
- **Evidence:** `tests/unit/test_forze_postgres/test_startup_schema_checks.py::TestAClientOpenedOutsideThePlan`, `::TestAPartitionedIntrospector`, `::TestTheFrameworkStep::test_none_when_no_step_provides_the_client`; `tests/unit/test_forze/application/execution/test_lifecycle_contributors.py::TestContributedSteps::test_a_contributed_step_joins_the_plan_after_the_step_it_requires` (the plan a contributor is given).
- **Class:** `spec-gap`, from a review of the PR: the RFC's protocol passes only the specs, and its expectations are
  filtered by `covers` alone; neither the client a check runs after nor a step that covers a
  route it will skip was considered.
- **Proposed row:** amend row 2: "`LifecycleContributor.lifecycle_steps(specs, plan)` gets the
  plan as passed; a module adds no step whose requirements the plan cannot meet, and reports its
  routes instead." Amend row 4: "`startup_expectations(specs, plan)` returns the findings that
  stand for the plan with every contributed step; the module decides which `covers` it trusts."
  Amend row 12: "...its routes are findings whatever a step covers."

## D-543 — One check after the migrations; a rebuilt runtime adds no second one

- **Touches:** rows 2, 5, 7; review findings 5 (a hand-built hook step without `covers`),
  6 (`ExecutionRuntime(lifecycle=rt.lifecycle, ...)` refused a duplicate id) and 7 (framework
  and application routes in separate steps; no way to order the checks after a migration step).
- **Built:** `PostgresDepsModule` adds a step over the framework routes the plan does not
  already cover. So `PostgresLifecycleModule(documents=, specs=)` now validates every bound
  route, framework ones included, in one step, and the deps module adds nothing; one boot names
  every drifted table. A runtime rebuilt from `rt.lifecycle` finds the framework routes covered
  by the step it carries and adds no second one, so `runtime.lifecycle` keeps returning the
  merged plan (the round-trip option, not a separate property). Ordering: new
  `GraphStep.after`, capabilities a step runs after when some step provides them, with no error
  when none does; the schema-check builder sets `after=(POSTGRES_MIGRATIONS_CAPABILITY,)`
  (`"postgres.migrations"`, exported from `forze_postgres`), so an application's migration step
  that provides it runs first on every path (contributed, `documents=`, `schema_specs=`), in
  concurrent waves too. A soft edge in the graph builder was preferred over a contributor that
  adds `requires` only when it sees a provider: the `documents=` and `schema_specs=` steps are
  built by a lifecycle module that never sees the plan. Finding 5: no builder change; a
  migration step providing the capability removes the reason to hand-build the step (adding
  `depends_on`), and the docs and the builder's docstring say a hand-built step sets `covers`.
  The owned-table check and the catalog warmup do not take `after`; out of this scope.
- **Evidence:** `tests/unit/test_forze_postgres/test_startup_schema_checks.py::TestOneCheckAfterTheMigrations` (one step, one boot naming both, the check after `migrate` for the framework and `documents=` paths, the rebuilt runtime); `tests/unit/test_forze/application/execution/test_planning_builders.py::TestGraphFromSequence::test_after_*`; `tests/integration/test_forze_postgres/test_pg_startup_schema_checks.py::test_one_boot_names_a_drifted_framework_table_and_an_application_one`. The rebuilt-runtime test passed once the previous group's coverage skip landed; it fails when that skip is reverted (sabotage pass).
- **Class:** `drift` and `spec-gap`, from a review of the PR: `spec-gap` for rows 5 and 7 (a migration step and a plan read back were not
  considered; row 7's split made one boot stop at the first step) and drift for row 2, whose
  "a duplicate step id is refused" still holds for a genuine collision but no longer for a
  contributed step whose routes are already covered.
- **Proposed row:** amend row 5: "The contributed step requires `postgres.client` and runs
  `after` `postgres.migrations` when a step provides it." Amend row 7: "`documents=` validates
  every bound route, framework ones included, in one step; the deps module adds a step only
  for framework routes no step covers." Amend row 2: "...A duplicate step id is refused; a
  module adds no step for checks the plan already makes."

## D-544 — The refusal names both fixes; a per-request relation has its own rule

- **Touches:** rows 6 (`LOCKED`, honoured: the posture's handling is unchanged, only the text),
  11, 12, 13; review findings 3 (the refusal ended "Fix the settings, or declare the
  environment non-production") and 4 (a route on a per-tenant relation got the generic rule,
  whose fix cannot clear it).
- **Built:** `refuse_findings` now ends "Fix each one, exempt it by its target with
  `Exempt(target=..., reason=...)`, or declare the environment non-production", for every
  posture refusal. The other fix is in the Postgres rule itself: the generic rule is now
  `not validated at startup; wire PostgresLifecycleModule(documents=, specs=)`. Two rules name
  causes no wiring fixes and say so: `...: the introspector is partitioned, so only an Exempt
  accepts it` and the new `...: its relation is resolved per request, so only an Exempt accepts
  it`, for a route whose read, write or history relation is dynamic and that no step covers.
  Rule order: partitioned, covered (no finding), per-request, no registry, no client step,
  generic. The docs table lists all five.
- **Evidence:** `tests/unit/test_forze_postgres/test_startup_schema_checks.py::TestEveryRouteIsExpected::test_the_refusal_names_both_fixes`, `::test_a_route_on_a_per_request_relation_names_why_only_an_exemption_accepts_it`, `::test_one_finding_per_route_naming_the_cause`; `tests/unit/test_forze/application/execution/test_lifecycle_contributors.py::TestExpectationsNoStepCovers::test_production_refuses_each_one` (seen failing against the previous refusal text).
- **Class:** `spec-gap`, from a review of the PR: row 13 fixes the target, but no row says what a refusal or a rule tells
  the operator to do, and row 12's cause list omits the dynamic relation that
  `postgres_document_schema_specs` already skipped.
- **Proposed row:** amend row 13: "...Each rule names its cause; a cause no wiring fixes says
  that only an `Exempt` accepts it, and the posture refusal names `Exempt`." Add to row 12:
  "A route on a dynamic relation that no step covers is a finding with its own rule."

## D-545 — The release table is keyed by read model, and lists every later column

- **Touches:** row 8 (`OPEN`, settled again); review finding 8 (the audit table's 0.25.0
  columns were missing, and a key by spec name misses a renamed spec).
- **Built:** `FRAMEWORK_COLUMNS_SINCE` is keyed by the read model's import path, matched over
  the model's MRO by `framework_columns_since`, so a renamed spec and a subclassed model keep the
  hint; it no longer depends on the spec being catalogued `FRAMEWORK`. A CHANGELOG sweep for
  columns added to a forze-owned document table after its first release found three: the
  role-binding table's `scope_tenant_id` (0.25.0), the audit table's `actor_ids` (0.10.0; the
  trail shipped in 0.9.0) and `surface`, `execution_id`, `correlation_id` (0.25.0), and the API-key
  account table's `actor_principal_id`, `hint`, `label` (0.4.0; releases checked with
  `git tag --contains`). Columns added to store tables (durable runs, outbox, idempotency,
  counters) are out of scope: store tables keep their opt-in check (row 9). The versioned
  correction's `subject_id`/`actor_ids` (0.10.0) were left out: its read model is the
  application's, not forze's. The refusal now names columns one release added together
  (`a, b were added in forze 0.25.0; ...`) instead of one sentence per column.
- **Evidence:** `tests/unit/test_forze_postgres/test_startup_schema_checks.py::TestTheReleaseAFrameworkColumnArrivedIn` (each key imports and names fields of its model; role bindings, API keys, audit; a renamed audit spec catalogued `AUTHOR`; an application model carries none; columns named together).
- **Class:** `drift`, from a review of the PR: row 8 was settled as "keyed by spec name" in D-524, which misses a
  renamed spec; the table also missed entries.
- **Proposed row:** settle row 8: "The release each later column of a forze-owned document table
  arrived in is recorded in `forze_postgres`, keyed by the import path of the read model and
  matched over its MRO."

## D-546 — `check_wiring` on a context without a runtime carries no startup-check finding

- **Touches:** row 14; review finding 9 (`check_wiring` through
  `forze.testing.context_from_modules` misses the findings, and its docstring suggested that
  route for tests).
- **Built:** docs only, as the review allowed. The `check_wiring` docstring keeps
  `runtime.scope_deps` as the example and says a context built without a runtime checks
  resolution only; the production-posture page and the wiring page say the same. A code fix is
  not trivial: `context_from_modules` has no lifecycle plan to judge a check against.
- **Evidence:** `src/forze/application/execution/operations/wiring.py` (`check_wiring` docstring), `pages/docs/running-in-prod/production-posture.md`, `pages/docs/writing-operation/wiring.md`.
- **Class:** `spec-gap`, from a review of the PR: row 14 carries the findings on the frozen registry, but no row says
  which contexts see them.
- **Proposed row:** amend row 14: "...Only a context resolved from the runtime's `scope_deps`
  carries the unmet expectations; one built from modules alone has no plan."

## D-572 — The catalog warmup and the owned-table check run after the migrations

- **Touches:** row 2, D-543's limit "the owned-table check and the catalog warmup do not take
  `after`".
- **Built:** both step builders set `after=(POSTGRES_MIGRATIONS_CAPABILITY,)`, as the schema-check
  builder does. In a concurrent plan the warmup could share a wave with the migration step and
  cache a static search relation's columns as they were before it; the document check reads
  through the same introspector cache, so it could refuse the boot over a column the migration had
  just added. The owned-table check could read a table the migration had not created yet. A plan
  with no step providing the capability orders both as before.
- **Evidence:** `test_startup_schema_checks.py::test_a_step_that_reads_the_catalog_runs_after_the_step_that_migrates`
  (warmup and owned) failed before the change, with both in the migration's wave.
- **Class:** `discovery`, from a review of the PR.
- **Proposed row:** none.

## D-598 — A step's claim does not accept a route on a per-request relation

- **Touches:** row 12, and D-544's rule order (partitioned, covered, per-request, ...).
- **Built:** the per-request rule now comes before coverage: partitioned, per-request, covered
  (no finding), no registry, no client step, generic. A route whose read, write or history
  relation is dynamic is a finding whatever a step covers, as a route behind a partitioned
  introspector already was. The framework's step never covers such a route, since
  `postgres_document_schema_specs` skips it, so only a hand-built step could claim one, and its
  claim let a production boot accept the route with no `Exempt`, although the rule says only an
  `Exempt` accepts it.
- **Evidence:** `tests/unit/test_forze_postgres/test_startup_schema_checks.py::TestEveryRouteIsExpected::test_a_step_claiming_a_per_request_route_does_not_accept_it`
  (failed against the previous order: the runtime built).
- **Class:** `spec-gap`, from a review of the PR: D-544's proposed row 12 says "a route on a
  dynamic relation that no step covers", which leaves a covered one accepted.
- **Proposed row:** amend D-544's addition to row 12: "A route on a dynamic relation is a finding
  with its own rule, whatever a step covers."

## Close-out: `LOCKED` rows

- **Row 1, honored.** With a spec registry, a static, unpartitioned introspector and a step of
  the plan that provides `postgres.client`, `PostgresDepsModule` adds a step validating every
  bound route catalogued `FRAMEWORK` that no step of the plan already covers, and a missing
  column raises `postgres_schema_validation_failed` at startup. Nothing reads leniently. Without
  a registry, behind a partitioned introspector, or with no step providing `postgres.client`
  (D-542), it adds no step and the routes are findings (rows 11, 12): refused under a production
  posture unless exempted, logged once outside it (row 6).
  Evidence: `test_pg_startup_schema_checks.py::test_a_role_binding_table_without_its_tenant_column_refuses_the_boot`.
- **Row 6, honored.** The runtime passes the unmet expectations to `ProductionPosture.enforce`
  with the module findings, so `Exempt` and `non_production` apply unchanged; with no posture, or
  in a non-production environment, it logs them once at construction. The posture's strict
  default is untouched. Evidence: `test_lifecycle_contributors.py::TestExpectationsNoStepCovers`
  (`test_production_refuses_each_one`, `test_an_exemption_accepts_its_target_and_not_its_neighbour`,
  `test_outside_production_they_are_logged_once`).

---

# Unit 62 · RFC 0089 P2 — rerank over a Cohere-style `/v1/rerank` (#1069)

Branch `feat/http-rerank`, PR #1069. §12's P2 in full: the rerank contract, the `cohere` HTTP
provider, the mock, docs and tests (§5.2–§5.4). Row 10 was `OPEN` and is settled here, with a
second protocol for DashScope's compatible endpoint; row 13 stays unsettled for rerank as it is for
embeddings (D-446). No `LOCKED` row was departed from.

**Drift count: 4.** Fourteen entries, D-529 to D-541 and D-597: six `spec-gap`, four `discovery`,
four `drift`. A review of the PR found the four drifts (D-536 to D-539, each a guarantee the plane or a
row already stated and the providers missed, two of them in P1's embeddings provider) and a test
double that proved less than D-530 claimed (D-540).

## D-529 — DashScope's compatible endpoint serves rerank, so P2 ships it as a second protocol

- **Touches:** row 10 (`OPEN`), "whether DashScope's compatible endpoint serves rerank is checked when P2 starts".
- **Built:** checked on 2026-12-04 against DashScope's published API reference
  (help.aliyun.com/en/model-studio/text-rerank-api, docs.qwencloud.com/api-reference/rerank/openai-rerank).
  It does: `POST {base}/compatible-api/v1/reranks` with `{model, query, documents, top_n, instruct?}`,
  answering `{results: [{index, relevance_score}], usage: {total_tokens}}`. That is the `cohere` request and reply
  at a different path: `reranks`, plural, under `/compatible-api` rather than embeddings' `/compatible-mode`. So
  `protocol="cohere"` cannot reach it. `HttpRerankConfig.protocol` takes `"cohere"` (`/v1/rerank`) or
  `"dashscope_compatible"` (`/v1/reranks`). Both share one adapter; only the path differs (`RERANK_PATHS` in
  `src/forze_inference/http/adapters/rerank.py`). `protocol` is required, with no default, as on
  `HttpInferenceConfig`. DashScope documents its scores as relative to one request, so the docs example leaves
  `scores_comparable_across_requests` off and sets `max_documents_per_request=500`, its documented limit.
- **Evidence:** `tests/unit/test_forze_inference/test_http_rerank.py::TestRerankWire::test_the_dashscope_shape_posts_to_its_own_path`.
  It fails when the `dashscope_compatible` path is set to `/v1/rerank` (sabotage sweep, mutant "dashscope path
  wrong"). No call was made to the real endpoint. The wire shape is taken from the vendor's docs only.
- **Class:** `discovery`: the RFC deferred the check to the start of P2, and the answer (same shape, different
  path) only came from doing it.
- **Proposed row:** `ASSUMED`. Rerank wire shapes: P2 ships `cohere` (`POST /v1/rerank`) and
  `dashscope_compatible` (the same request and reply at `POST /v1/reranks`, under DashScope's `/compatible-api`
  base). TEI's `/rerank` and DashScope's native API are added when a deployment needs them. Supersedes row 10. Awaiting the maintainer.

## D-530 — No served reranker runs in CI either: the provider's conformance leg runs over a fake transport

- **Touches:** row 13 (`OPEN`), §6 "an integration test against a served reranker in a container", and D-446's
  proposed row for embeddings.
- **Built:** no container test. The `cohere` leg of the new `rerank` conformance plane runs the shared battery
  over an `httpx.MockTransport` server. That server scores by the mock's word overlap and answers worst first,
  with ties in reverse, so a provider that kept the server's order would fail. 33 further unit tests cover the
  wire, groups, reply refusals, config refusals, budget, tenancy and lifecycle.
- **Evidence:** D-446 holds for rerank. The candidate servers (TEI, vLLM, Infinity) download model weights from
  the hub when they start, so a CI job depending on them fails whenever that download does. Also, TEI's
  `/rerank` is not the `cohere` shape: it takes `texts` and answers a bare list of `{index, score}`. A TEI
  container would therefore not exercise this protocol at all. The plane's legs are
  `tests/unit/test_forze_mock/test_mock_rerank.py::test_rerank_battery` and
  `tests/unit/test_forze_inference/test_http_rerank.py::test_rerank_battery`. `just conformance-check` passes
  with the plane declared.
- **Class:** `discovery`: carried over from D-446, and confirmed for the rerank servers.
- **Proposed row:** `ASSUMED`. No served embeddings or rerank model runs in CI, for now. Both providers are tested
  over a fake transport speaking their wire shape, because the published server images download weights at start.
  Weights baked into an image or cached in CI would lift this. Widens D-446's proposed row to rerank, and
  supersedes row 13. Awaiting the maintainer.

## D-531 — The rerank module has its own client key and lifecycle step

- **Touches:** §5.3, "`HttpRerankDepsModule(client, models=...)` over the same client"; row 15, by analogy.
- **Built:** "the same client" is read as the same client type (`InferenceHttpClientPort`), not the same key.
  The module binds its client under `RerankHttpClientDepKey` ("rerank_http_client"), which
  `rerank_http_lifecycle_step(base_url)` opens and closes. The key and step are exported from
  `forze_inference.http`.
- **Evidence:** `TestRerankLifecycle::test_rerank_opens_its_own_client` wires the rerank and embeddings modules
  together, opens only the rerank step, and shows that only the rerank client is open. It fails when the factory
  resolves `EmbeddingsHttpClientDepKey` ("shared client key") and when the step opens the wrong key ("step opens
  wrong key"). Sharing `EmbeddingsHttpClientDepKey` would also make the two modules collide on one plain key when
  both are wired.
- **Class:** `spec-gap`: row 15 settled this for embeddings, for a reason that applies to rerank word for word
  (rerank usually comes from yet another server), but no row says it.
- **Proposed row:** `ASSUMED`. The rerank module's client has its own dep key and lifecycle step
  (`RerankHttpClientDepKey`, `rerank_http_lifecycle_step`), as embeddings' does under row 15. Awaiting the maintainer.

## D-532 — A model answer without exactly one finite score per document is refused

- **Touches:** nothing in the table covers this. Row 4 is the embeddings counterpart; row 11's "the wire asks
  for every score" depends on it.
- **Built:** `checked_scores` refuses with `infrastructure`, code `rerank_reply_mismatch`, any of these: a
  `results` that is not a list, a result that is not an object, an index that is not an integer, is a boolean,
  is out of range or is repeated, a score that is not a finite number, or fewer scores than documents sent. The
  mock passes a programmed scorer's output through the same check, so a mis-programmed scorer fails where a
  mis-shaped reply would.
- **Evidence:** `TestRerankReplyRefusals` (9 cases) and
  `test_mock_rerank.py::TestMockRerankRegistry::test_a_scorer_that_does_not_fit_fails_as_a_reply_would`
  (3 cases). Mutants removing the range, repeat, boolean, finite, count and list checks each fail at least one.
- **Class:** `spec-gap`: without the check, a server that drops scores leaves the tie order and the group merge of
  row 11 resting on whatever came back, and the spec does not say what to do.
- **Proposed row:** `ASSUMED`. A rerank reply must hold exactly one finite score per document sent, by `index`.
  Otherwise it is `infrastructure`, code `rerank_reply_mismatch`. The mock checks a programmed scorer the same way. Awaiting the maintainer.

## D-533 — Call refusals: a `top_n` below 1 is refused, and both refusals carry codes

- **Touches:** row 12 (`ASSUMED`), which names the kind (`validation`) but no code; nothing covers `top_n`'s range.
- **Built:** `check_rerank_call` runs before any budget check, model resolution or call. It refuses a `top_n`
  that is not an integer of at least 1, booleans included (`validation`, `rerank_invalid_top_n`), and more
  documents than `RerankSpec.max_documents` (`validation`, `rerank_too_many_documents`). A `top_n` larger than
  the document count returns every hit. `RerankSpec.max_documents` below 1 is refused at construction
  (`configuration`).
- **Evidence:** battery checks `check_a_top_n_below_one_is_refused_first` and
  `check_more_documents_than_the_spec_allows_are_refused_first` on both legs, and
  `test_rerank.py::test_a_spec_cap_below_one_is_refused`. Mutants "no top_n refusal", "bool top_n allowed",
  "no max_documents refusal" and "spec cap unchecked" each fail.
- **Class:** `spec-gap`: the port takes `top_n: int | None`, and the spec does not say what 0 or a negative means.
- **Proposed row:** `ASSUMED`. `top_n` is `None` or an integer of at least 1, otherwise `validation`
  (`rerank_invalid_top_n`) before any call. Over `max_documents` is `rerank_too_many_documents`. Awaiting the maintainer.

## D-534 — Rerank token usage reaches the inference meter, from `prompt_tokens` or `total_tokens`

- **Touches:** §4's goal "usage on the meter"; §5.3 is silent.
- **Built:** each request's `usage.prompt_tokens`, or `usage.total_tokens` when the server reports only that
  (vLLM, DashScope), goes to `record_inference_usage(model, input_tokens=...)` and onto the span as input tokens.
  Every token a rerank spends is input. Cohere's `meta.billed_units.search_units` is not tokens, and is not
  recorded.
- **Evidence:** `TestRerankWire::test_usage_reaches_the_meter_per_request[prompt]` and `[total-only]`. The second
  fails without the fallback (mutant "no total_tokens fallback").
- **Class:** `spec-gap`: the goal states it, but the section on the provider does not say which field counts.
- **Proposed row:** `ASSUMED`. Rerank token usage goes to `record_inference_usage` as input tokens, from
  `usage.prompt_tokens`, else `usage.total_tokens`. Search units are not recorded. Awaiting the maintainer.

## D-535 — The ordering and checks are public helpers on the contract

- **Touches:** §5.2 (the contract surface), row 9.
- **Built:** `forze.application.contracts.rerank` exports `check_rerank_call`, `checked_scores`, `rank_hits` and
  `reply_mismatch`, with the three codes, beside the port, spec, hit and key. The mock and the HTTP provider both
  use them, so the order (descending score, ties by index, applied before the cut) exists in one place, ready for
  P3 and P4. The HTTP provider appends each group's scores in input order, so group offsets come from the
  positions and are not added by hand.
- **Evidence:** the battery runs against both adapters through these helpers. Mutants in `rank_hits` ("ties by
  higher index", "no sort", "no top_n cut") fail on both legs, and "groups lose offsets" fails
  `test_grouped_hits_index_the_calls_own_documents`.
- **Class:** `spec-gap`: the spec defines the port but not where its shared rules live.
- **Proposed row:** none. This is a placement choice, and it is reversible without breaking callers of the port.

## D-536 — A token count that is negative, fractional or a bool is not metered, by one rule for every adapter

- **Touches:** §4's goal "the same operational guarantees as the inference plane: ... usage on the meter"; row 7. D-534.
- **Built:** `usage_count(value)` in `forze_inference/http/protocols/generation.py` returns a non-negative,
  non-bool int, or `None`. The generation dialects' `token_usage`, `HttpEmbeddingsAdapter._account` and
  `HttpRerankAdapter._account` all use it. Before this, the embeddings and rerank providers metered any int, so
  `prompt_tokens: 50` followed by `-45` recorded 5. Rerank still falls back to `total_tokens` when `prompt_tokens`
  is not a count. A `prompt_tokens: 0` is a count, so it wins over `total_tokens`, as the review's probe f1b showed.
- **Evidence:** `test_http_rerank.py::TestRerankWire::test_a_count_that_is_not_a_token_count_is_not_metered` (4
  cases) and `test_http_embeddings.py::TestEmbeddingsWire::test_a_count_that_is_not_a_token_count_is_not_metered`
  (3 cases). The `negative` cases failed before the fix, and mutants "usage_count allows negatives", "rerank meters
  raw ints" and "embeddings meters raw ints" each fail them.
- **Class:** `drift`, from a review of the PR: the inference plane already refused negative counts, and both providers were built without
  that rule. The embeddings gap dates from P1.
- **Proposed row:** none. Row 7 stands, and the plane's existing rule now covers the two providers.

## D-537 — A reply number too large for a float is refused as a mismatch, not a raw `OverflowError`

- **Touches:** row 4 (`LOCKED`, embeddings: a reply that does not fit is `infrastructure`,
  `embeddings_dimension_mismatch`). D-532.
- **Built:** `checked_scores` in `contracts/rerank/ranking.py` and the embeddings vector check each convert a value
  to float first, through a local `_finite`, and treat an `OverflowError` as "not a finite number". A 401-digit
  integer score or vector value now raises `rerank_reply_mismatch` or `embeddings_dimension_mismatch`, not a raw
  `OverflowError`. The row is honoured now. Before the fix it was broken by an exception escaping the refusal path.
- **Evidence:** the `huge-integer` cases in `TestRerankReplyRefusals` and `TestEmbeddingsReplyRefusals` failed with
  `OverflowError` before the fix. Mutants "rank overflow unguarded" and "embeddings overflow unguarded" fail them.
- **Class:** `drift`, from a review of the PR: row 4 covers every reply that does not fit, and this one escaped it.
- **Proposed row:** none.

## D-538 — A text value for a boolean switch is refused at construction

- **Touches:** row 11 (`ASSUMED`: grouping only with `scores_comparable_across_requests=True`).
- **Built:** `HttpRerankConfig` refuses a `scores_comparable_across_requests` that is not a bool (`configuration`).
  The text `"false"`, as configuration read from the environment gives it, used to merge groups. The same class
  existed in P1's `HttpEmbeddingsConfig.send_dimensions` (`"false"` sent the dimensions), which now refuses a non-bool
  the same way. `acknowledge_data_egress` was already safe through the egress gate. The inherited `tenant_aware` is
  left alone; see the report.
- **Evidence:** `TestRerankConfigRefusals::test_a_merge_switch_that_is_not_a_bool_is_refused` and
  `TestEmbeddingsConfigRefusals::test_a_dimensions_switch_that_is_not_a_bool_is_refused` (3 cases each) failed
  before the fix. Mutants "merge switch read truthily" and "dimensions switch read truthily" fail them.
- **Class:** `drift`, from a review of the PR: row 11 says merging needs `True`, and a truthy string merged.
- **Proposed row:** none.

## D-539 — The provider sends the documents it checked

- **Touches:** row 12 (`ASSUMED`: more documents than `RerankSpec.max_documents` is a `validation` error before
  any call).
- **Built:** `HttpRerankAdapter.rerank` takes `tuple(documents)` before `check_rerank_call` and uses only that
  snapshot afterwards. The caller's list was checked, then the model name was awaited, then the same list object
  was sent. A list appended to in between reached the wire over the cap, with texts no check had seen.
- **Evidence:** `TestRerankTenancy::test_documents_changed_while_the_model_resolves_are_not_sent`. Its model
  resolver appends a third text to a two-text call on the capped spec. Before the fix the request carried three
  texts. Mutant "no documents snapshot" fails it.
- **Class:** `drift`, from a review of the PR: row 12 promises the cap holds for what is sent, and it did not.
- **Proposed row:** none.

## D-540 — The fake rerank server lists each tie against index order, so the tie checks prove something

- **Touches:** row 11 ("the provider applies the tie order before cutting to `top_n`"). This corrects the
  **Evidence** of D-530, and of the battery's docstring.
- **Built:** the fake server in `test_http_rerank.py` sorted its reply by `(score, index)`, so ties already arrived
  in index order. D-530's claim that it answered "with ties in reverse" was false. A provider breaking
  ties by the server's order passed the whole battery and `test_ties_are_broken_before_the_cut`. The server now
  sorts by `(score, -index)`. `test_the_fake_server_lists_each_tie_from_the_highest_index` pins the double, and
  the comments say what it does. The provider's code was right throughout.
- **Evidence:** the review's mutant, a provider taking the server's list and stable-sorting by score only, now
  fails `check_ties_go_to_the_lower_index`, `check_top_n_cuts_after_the_order` and `test_ties_are_broken_before_the_cut`
  (probe `test_f4_mutant_passes_*` in `scratchpad/test_review-0089_rerank.py`, run against HEAD). The pin test fails
  on the old sort, and mutant "fake server ties ascending" fails it. A stable sort by score alone inside `rank_hits`
  remains an equivalent mutant for both adapters: each builds its scores in input order, so a stable sort keeps
  ties in index order.
- **Class:** `discovery`, from a review of the PR, not counted as drift, because the code met row 11. The defect was in the test double and in D-530's evidence.
- **Proposed row:** none.

## D-541 — `rank_hits` says it trusts its `top_n`

- **Touches:** nothing in the table covers this. It concerns D-535.
- **Built:** the smaller of the review's two options. `rank_hits`'s docstring and the rerank reference page say to
  run `check_rerank_call` first, because a negative `top_n` slices hits from the end. No runtime check was added.
- **Evidence:** documentation only; no test.
- **Class:** `spec-gap`, from a review of the PR: the helpers' preconditions were not stated.
- **Proposed row:** none.

## D-597 — The model mocks refuse an untenanted call on a tenant-aware route

- **Touches:** nothing in the table names the mock's tenancy for model routes; row 11's parity
  between the mock and the providers is the nearest.
- **Built:** `ConfigurableMockRerank`, `ConfigurableMockInference` and `ConfigurableMockEmbeddings`
  read the route's `MockRouteConfig` and refuse a tenant-aware route with no tenant bound
  (`tenant_required`), through one `_route_tenant` helper the document scope now shares. A route
  that is not tenant-aware, or has no config, needs no tenant, as before.
- **Evidence:** `tests/unit/test_forze_mock/test_mock_model_tenancy.py`: the refusal, a bound tenant
  served and an untenanted route served, for each of the three ports. Removing the check from any
  one factory fails its case.
- **Class:** `discovery`, from a review of the PR: the rerank mock skipped the refusal the HTTP
  adapter makes when it resolves its model per tenant, and the inference and embeddings mocks,
  from P1 and before, skipped it the same way.

---

# Unit 63 · RFC 0097 P2 — a client per storage, with credentials at runtime (#1070)

Branch `feat/s3-runtime-credentials`, PR #1070. §12's P2: §5.2–§5.3, the refusal code, the
per-storage tier derivation, the unit suite, the two-endpoint integration test, the battery leg and
the docs. Row 10 was `OPEN` and is settled here. No `LOCKED` row was departed from.

**Drift count: 2.** Twenty-four entries, D-547 to D-556, D-558 to D-561, D-573 to D-579 and
D-599 to D-601: thirteen `spec-gap`, eight `discovery`, two `drift`, one `irreducible`. One drift is row 7's list of rejection
codes, which a live store showed to miss the bare `403` of a refused `HEAD`; the other is row 6,
whose code a lease that runs out or an expired set also raises (D-578). An independent review of the PR found
a readiness check that never recovered once its credentials went stale, a client that reopened
after `close()`, an invalidation lost during `initialize`, and presigned URLs that outlived their
credentials; D-558 to D-561 record the fixes. A later review of the PR found six more, among them a shutdown that left
clients open after one close failed and a scope that mixed two credential sets; D-573 to D-579
record the fixes.

## D-547 — Row 10 decided: a small holder, not `GuardedLruRegistry`

- **Touches:** row 10 (`OPEN`), row 9.
- **Built:** `DeferredS3Client` keeps one live inner `S3Client` and a set of draining ones. A scope leases the live one (`users += 1`) and binds it to a per-client context variable, so nested calls and tasks the scope starts reuse it; a replaced client is marked retired and closes when its last scope exits, at once if none holds it. Single-flight resolution reuses `LeaderFollowerLane` (leader runs the provider inline, followers share its result or its error). `GuardedLruRegistry` was not used: keyed by fingerprint, a set that returns while its old client still drains (A → B → A) waits on `_await_not_draining`; its `create` callback takes only the key, so the credentials would ride in a side map; and `health()` needs "the live client if any" without creating one, which `use()` cannot give.
- **Evidence:** `tests/unit/test_forze_s3/test_deferred_client.py::TestRotationScopes::test_a_scope_on_the_old_set_outlives_a_rotation` (a scope on the old set survives a rotation, a call from another request uses the new set within a 1 s timeout, the old client closes after the scope exits), `test_close_closes_live_and_draining_clients`.
- **Class:** `discovery`: the row was left for this test to settle.
- **Proposed row:** 10 `ASSUMED` — one live inner client per `DeferredS3Client` plus a draining set with per-client lease counts; single-flight through `LeaderFollowerLane`. Not `GuardedLruRegistry`, whose slot-keyed drain wait and create-by-key shape do not fit one rotating slot.

## D-548 — A refused `HEAD` (bare `403`) counts as a rejection

- **Touches:** row 7 (`ASSUMED`): the four rejection codes.
- **Built:** `REJECTION_CODES` = `ExpiredToken`, `InvalidAccessKeyId`, `InvalidToken`, `SignatureDoesNotMatch` and `"403"`. A `HEAD` response has no body, so botocore reports a refused `HEAD` as the bare status. Every adapter write starts with `ensure_bucket` → `HEAD` bucket, so with the four codes only, an upload signed with credentials the store no longer takes fails as `S3 client error (403)` forever and never marks the set stale. A `403` for another reason (a bucket policy) costs one provider call per refused `HEAD`; an equal fingerprint builds no client. `AccessDenied` (a `GET`'s policy refusal, which has a body) is not a rejection.
- **Evidence:** reproduced against RustFS: `tests/integration/test_forze_s3/test_s3_deferred_credentials.py` — the mirror's first upload with an unknown key failed with `S3 client error (403)` from `ensure_bucket`, and with the four codes the next upload failed the same way (run before the change); with `"403"` it resolves a working set. Unit: `test_deferred_client.py::TestStaleness::test_a_refused_head_counts_as_a_rejection`.
- **Class:** `drift`: row 7 names four codes, and only a live store showed that the write path's first request carries no error code.
- **Proposed row:** 7 `ASSUMED` — rejection codes `ExpiredToken`, `InvalidAccessKeyId`, `InvalidToken`, `SignatureDoesNotMatch`, and a bodiless `403` (a refused `HEAD`).

## D-549 — `DeferredS3Client`'s own port methods refuse outside a bound scope

- **Touches:** row 4 (`ASSUMED`, `DeferredS3Client(S3ClientPort)` with `bound(ctx)`); the RFC is silent on what the client's own port methods do.
- **Built:** `DeferredS3Client` is an `S3ClientPort` (so `S3StorageConfig.client: S3ClientPort | None` and the module's `client` both accept it), and `_build_adapter` hands the adapter `client.bound(ctx)` whichever of the two it came from. Its own port methods, called with no execution context, reuse a lease a bound scope holds in the same context, and otherwise raise `configuration` ("reach it through a storage port, or through bound(ctx)") without calling the provider. `health()`, `startup()`, `close()` and `invalidate()` work on the client itself. The bound view's `close()` does nothing: the client that made it closes the inner clients.
- **Evidence:** `test_deferred_client.py::TestRefusal::test_own_port_methods_refuse_outside_a_bound_scope`; `test_deps.py::test_a_deferred_client_reaches_the_adapter_bound_to_the_call`.
- **Class:** `spec-gap`: the provider needs the call's context, which the client's own methods do not have.
- **Proposed row:** 4 addendum `ASSUMED` — the client's own port methods run only inside a scope a bound view opened; outside one they refuse with `configuration`.

## D-550 — `invalidate()` marks stale; the stale client closes at the next resolution

- **Touches:** row 7 trigger 1, row 8, §1 "a re-lock drops the clients built from unsealed credentials".
- **Built:** `invalidate()` is sync and only marks the live set stale (and bumps an epoch, so an invalidation during an in-flight resolution makes its result stale too). The next call resolves: an equal fingerprint keeps the client (the §6 test "an equal fingerprint builds no client" needs the client kept until then); a new set replaces it; a provider that raises or returns `None` retires it. So after a re-lock the inner client holding the unsealed secret closes at the next call, which fails with `core.crypto.locked`, or at `close()`, not at `lock()` itself. Scheduling a close from the sync callback would need a detached task and would break the equal-fingerprint rule.
- **Evidence:** `test_deferred_client.py::TestStaleness::test_invalidate_resolves_once_and_an_equal_set_builds_nothing`, `test_stale_credentials_are_never_used_once_the_provider_has_none` (old client unused and closed), `test_invalidate_while_resolving_resolves_again`.
- **Class:** `spec-gap`: the RFC's "drops" and "equal fingerprint builds nothing" meet at `invalidate()` without saying when the client closes.
- **Proposed row:** 8 addendum `ASSUMED` — a failed resolution of a stale set closes the client built from it (after its scopes exit); `invalidate()` itself closes nothing.

## D-551 — The per-storage tier derivation runs the module validator twice

- **Touches:** rows 3 and 15.
- **Built:** `ObjectStorageDepsModule` splits storages into those naming a client (`getattr(config, "client", None)`, so GCS configs without the field are unaffected) and those using the module's. The first group is validated with `client_is_routed=False`; the second with the module client's routing, and also when there are no storages at all (today's check). A routed client (`routed_client_type`) as a storage's own client is refused with `configuration`, code `s3_storage_tenancy_validation_failed`. A module whose storages lack a client while it has none is refused. The module's `client` is optional and is not registered when `None`.
- **Evidence:** `tests/unit/test_forze_s3/test_deps.py::test_a_storage_with_its_own_client_in_a_routed_module_is_not_dedicated`, `test_a_storage_with_its_own_client_derives_namespace_from_its_bucket`, `test_a_routed_client_named_per_storage_is_refused`, `test_a_storage_without_a_client_in_a_module_without_one_is_refused`, `test_a_module_whose_storages_all_name_a_client_needs_none`.
- **Class:** `spec-gap`: the RFC fixes the rule, not the mechanism.
- **Proposed row:** none.

## D-552 — `s3_lifecycle_step(client=...)` provides no capability

- **Touches:** row 2.
- **Built:** with `client=` the startup hook initializes that instance and the shutdown hook closes it; neither resolves `S3ClientDepKey`. The step then declares no `provides`: `LifecyclePlan` refuses a capability provided by two steps (`builders.py:39`), and `S3_CLIENT_CAPABILITY` means "the client under `S3ClientDepKey` is initialized", which the bucket step relies on.
- **Evidence:** `tests/unit/test_forze_s3/test_s3_lifecycle.py::test_s3_lifecycle_step_initializes_and_closes_a_named_client` (builds a plan holding both steps).
- **Class:** `discovery`: the duplicate-capability refusal showed up only when wiring two steps.
- **Proposed row:** none.

## D-553 — Refusal message and details

- **Touches:** row 6.
- **Built:** `exc.unavailable("Storage credentials are not available.", code=CREDENTIALS_UNAVAILABLE_CODE)`, no details: the `unavailable` kind shows its summary and code to the client, so the summary stays generic and names no endpoint or storage.
- **Evidence:** `test_deferred_client.py::TestRefusal::test_no_credentials_refuse_with_the_storage_code`.
- **Class:** `spec-gap`: wording only.
- **Proposed row:** none.

## D-554 — `refresh_margin` default kept at five minutes

- **Touches:** §10 "refresh_margin's default", row 7.
- **Built:** `timedelta(minutes=5)`, validated non-negative; `refresh_after` validated positive. RustFS's `AssumeRole` accepted `DurationSeconds=900` (STS's 15-minute minimum), which leaves ten minutes of use per set at the default.
- **Evidence:** `test_deferred_client.py::TestStaleness::test_expiry_inside_the_margin_resolves_once`, `TestCredentials::test_bad_client_settings_are_refused`; integration sets carry RustFS's `Expiration` as `expires_at`.
- **Class:** `spec-gap`: left for P2 by the RFC.
- **Proposed row:** none (§10 answered: five minutes).

## D-555 — Known adjacent issue (`RoutedS3Client` unleased access) is outside this phase

- **Touches:** §8 "`RoutedS3Client`'s unleased client access. Raised separately."
- **Built:** nothing. `DeferredS3Client` does not go through `RoutedTenantClientBase`, and a `RoutedS3Client` named as a storage's own client is refused, so P2 adds no path to the unleased `_get_client()` (`routed_client.py` storage base, every forwarded method) and does not make `guarded=True`'s "Unleased get()" refusal reachable.
- **Evidence:** `test_deps.py::test_a_routed_client_named_per_storage_is_refused`; `src/forze/application/contracts/tenancy/registry.py:243` (`get` raises on a guarded registry), `src/forze/application/integrations/storage/routed_client.py` (every method calls `_get_client()`).
- **Class:** `irreducible`: a pre-existing defect the RFC already parks.
- **Proposed row:** none.

## D-556 — A task a scope started keeps the replaced client until its call ends

- **Touches:** row 9 (`ASSUMED`): "a replaced client drains and closes after its last scope".
- **Built:** a call that reuses the lease its scope holds now takes a lease of its own, and
  releases it when the call ends. Before, a task the scope started with `asyncio.create_task`
  reused the scope's client without a lease, so when the scope exited after a rotation, the client
  closed under the task's call.
- **Evidence:** `tests/unit/test_forze_s3/test_deferred_client.py::TestRotationScopes::test_a_task_the_scope_started_keeps_the_old_client_until_its_call_ends`
  (seen failing before the change).
- **Class:** `spec-gap`: row 9 counts scopes, and a task a scope started outlives it.
- **Proposed row:** 9 addendum `ASSUMED` — every call on a leased client holds its own lease, so a
  task a scope started keeps the client past the scope's exit.

## D-558 — A stale set counts as no inner client for `health()`

- **Touches:** row 12 (`ASSUMED`): "reports ready until a live inner client says otherwise"; §5.3 **Health** ("With a live inner client it returns that client's answer").
- **Built:** `health()` checked `self._live` for `None` or `retired` only, so once the live set expired with no traffic, or after `invalidate()` or a store rejection, every probe ran `list_buckets` with the dead set and returned not ready. The readiness probe then kept the pod out of traffic, no call reached `_acquire`, and nothing ever resolved a new set. Now a live inner client that `_is_stale` reports takes the same branch as no inner client: `("deferred", True)`, no provider call.
- **Evidence:** `tests/unit/test_forze_s3/test_deferred_client.py::TestStaleness::test_health_reports_deferred_once_the_set_is_stale[expired]` and `[invalidated]` (both seen failing before the change with `('ok', True) == ('deferred', True)`; the fake's `health()` answers `ok`, so the old code probed the stale client; the provider count stays 1). Sabotage (drop `self._is_stale(inner)` from the guard): both fail.
- **Class:** `spec-gap`, from an independent review of the PR: the RFC wrote "a live inner client" where its own reasoning (a probe that holds traffic blocks the only path that resolves) covers a stale one too; knowable at design time.
- **Proposed row:** 12 amendment `ASSUMED` — `health()` reports `("deferred", True)` while there is no live inner client or its set is stale (expired or inside `refresh_margin`, invalidated, rejected, past `refresh_after`); it never probes with a stale set and never calls the provider.

## D-559 — A closed `DeferredS3Client` refuses calls and closes what a late resolution builds

- **Touches:** row 11 (`ASSUMED`): `startup()` and `close()`; the RFC is silent on `close()` racing a resolution and on calls after `close()`.
- **Built:** a `_closed` flag set first in `close()`. `_use` refuses every call after it, nested ones included, with `exc.internal("DeferredS3Client is closed.")`; `internal` matches what a closed plain `S3Client` raises (`S3 client is not initialized`, checked by calling `list_objects` on one after `close()`). `_resolve` checks the flag after the new inner client's `initialize` and, when set, closes that client and raises the same refusal instead of installing it, so a resolution in flight across `close()` leaves nothing open. Before, the late resolution installed a client nothing closed, and any call after `close()` built another.
- **Evidence:** `tests/unit/test_forze_s3/test_deferred_client.py::TestRotationScopes::test_calls_after_close_refuse_and_build_nothing`, `test_a_resolution_finishing_after_close_closes_its_client` (both seen failing before the change). Sabotage: dropping the post-`initialize` check fails the second (the call succeeds on an installed client); dropping the `_use` check fails the first (a second provider call and a second inner client).
- **Class:** `spec-gap`, from an independent review of the PR: a lifecycle `close()` meeting a lazy single-flight resolution is knowable from the design; row 11 names `close()` without saying what it leaves behind.
- **Proposed row:** 11 addendum `ASSUMED` — after `close()`, calls refuse with `internal`, as a closed `S3Client` does, and a resolution that finishes after `close()` closes the client it built rather than installing it.

## D-560 — The invalidation check runs after the inner client initializes

- **Touches:** row 8 (`ASSUMED`): stale credentials are never used again; D-550's epoch ("an invalidation during an in-flight resolution makes its result stale too").
- **Built:** `_resolve` compared the epoch before `await client.initialize(...)`, so an `invalidate()` during that await was lost and the set it revoked went live as fresh. The comparison now runs where each result is kept: on the equal-fingerprint path (no await after the provider) and when the new `_Inner` is built, after `initialize`. Not reachable with today's `S3Client`, whose `initialize` does not yield (checked: a task scheduled before it does not run during it); it becomes reachable once `initialize` does real I/O.
- **Evidence:** `tests/unit/test_forze_s3/test_deferred_client.py::TestStaleness::test_invalidate_while_the_client_initializes_resolves_again`, with a class-level `init_gate` on the fake inner client (seen failing before the change: one provider call instead of two). Sabotage (compare the epoch before `initialize` again): it fails.
- **Class:** `discovery`, from an independent review of the PR: the epoch is a build-time mechanism (D-550), and where its window ends depends on the last await in the resolution, which only the code has.
- **Proposed row:** none — row 8 already requires it; the fix makes the code meet it.

## D-561 — A presigned URL lasts no longer than the set that signed it

- **Touches:** row 4 (`ASSUMED`): `S3ClientCredentials.expires_at`; the RFC is silent on presigned URLs from a deferred client.
- **Built:** the three presign forwards (`presign_download_url`, `presign_upload_url`, `presign_multipart_part`) pass `expires_in` through `_url_lifetime`, called inside the scope so it reads the leased `_Inner` from the scope's hold (the set that signs, not whichever is live by then). It validates the caller's window first with `presign_expiry_seconds`, so a window past the 7-day cap is still refused rather than hidden by the cut; with no `expires_at` it returns the window unchanged; otherwise `min(expires_in, expires_at - now)`, so `S3Client`'s returned `expires_at` is when the URL stops verifying. A scope still open after its set expired (only reachable on a held lease, since a fresh acquire re-resolves inside `refresh_margin`) refuses with `unavailable`, `core.storage.credentials_unavailable`, rather than handing out a dead URL or passing a negative window on as a `validation` error. Revocation before `expires_at` is not predictable and is left alone; the docs page says so, and the CHANGELOG entry gains one sentence.
- **Evidence:** `tests/unit/test_forze_s3/test_deferred_client.py::TestPresign::test_a_url_ends_no_later_than_its_credentials` (parametrized over the three methods; a 6-minute set under `FrozenTimeSource` caps a 1-hour request to `_NOW + 6 min` and leaves a 2-minute one alone), `test_credentials_without_expiry_keep_the_window`, `test_an_out_of_range_window_is_still_refused`, `test_a_scope_that_outlived_its_set_refuses_to_sign`. All but the no-expiry test seen failing before the change. Sabotage: no cap fails the three parametrized cases; no window validation fails the out-of-range test; no expired-scope refusal fails the outlived-scope test.
- **Class:** `spec-gap`, from an independent review of the PR: the RFC introduces `expires_at` without saying what it does to URLs signed with the set, and `S3Client`'s own presign docstrings already note that temporary credentials bound a URL's life.
- **Proposed row:** new `ASSUMED` — a `DeferredS3Client`'s presigned URL lasts at most until the signing set's `expires_at`: `expires_in` is validated, then cut to the time left; a lease whose set has expired refuses to sign with `core.storage.credentials_unavailable`; early revocation is documented as unpredictable.

## D-573 — `close()` closes every inner client even when one close fails

- **Touches:** row 11 (`ASSUMED`): `startup()` and `close()`; D-559's row 11 addendum (what `close()` leaves behind).
- **Built:** `DeferredS3Client.close()` cleared `_live` and `_draining`, then awaited each inner `close()` in a plain loop, so one that raised or was cancelled left the rest open with no reference left to close them. Each inner is now retired and closed in turn with its failure (any `BaseException`, cancellation included) collected; once all have run, the first failure is raised. A loop rather than `AsyncExitStack`, because the stack raises the last failure, which can replace a cancellation with an ordinary error.
- **Evidence:** `tests/unit/test_forze_s3/test_deferred_client.py::TestRotationScopes::test_close_closes_every_client_when_one_close_fails[failure0]` (`RuntimeError`) and `[failure1]` (`CancelledError`), both seen failing before the change with `new.closed is True` false: the draining client's close raised first and the live one never closed.
- **Class:** `spec-gap`, from a review of the PR: row 11 names `close()` without saying what a failing inner close does to the others.
- **Proposed row:** 11 addendum `ASSUMED` — `close()` closes every inner client even when one close fails or is cancelled, then raises the first failure.

## D-574 — A readiness probe the store rejects marks the set stale

- **Touches:** row 12 (`ASSUMED`): `health()` reports ready until a live inner client says otherwise; row 7 (`ASSUMED`): a store rejection marks the credentials stale; D-558's row 12 amendment.
- **Built:** `health()` probed through `S3Client.health()`, which flattens any error to `str(e)`, so a non-expiring key revoked after its last call failed every probe with `InvalidAccessKeyId` and was never marked stale; with readiness gating traffic, no call ever came to resolve a new set. `health()` now runs `list_buckets` on the leased inner client itself and passes a failure to `_note_rejection`, as every port call does. A rejection code makes the set stale and the probe returns `("deferred", True)` at once (a stale set counts as none, D-558), still without calling the provider. Any other failure, such as `AccessDenied` for a policy without `s3:ListAllMyBuckets` or a connection error, keeps the set and returns `(str(error), False)` as before. Chosen: the probe reports deferred on the rejection it finds, rather than not ready once and deferred from the next probe, so a revoked key never takes a pod out of traffic.
- **Evidence:** `tests/unit/test_forze_s3/test_deferred_client.py::TestStaleness::test_a_probe_the_store_rejects_marks_the_set_stale` (seen failing before with `('An error occurred (InvalidAccessKeyId) ...', False) == ('deferred', True)`; the fake's `health()` mimicked `S3Client.health()` for the red run), and `tests/integration/test_forze_s3/test_s3_deferred_credentials.py::test_a_probe_the_store_rejects_lets_the_next_call_resolve` against RustFS (seen failing the same way, the store answering `InvalidAccessKeyId ... does not exist in our records`; a presign signs locally, so the unknown set goes live without meeting the store). Guard, green before and after: `test_a_probe_failing_otherwise_keeps_the_set[AccessDenied, ConnectionError]`.
- **Class:** `spec-gap`, from a review of the PR: row 7 lists rejection as a trigger for calls, row 12 has the probe use the live client, and neither says what a rejection seen by the probe does.
- **Proposed row:** 12 amendment `ASSUMED` — a probe the store rejects (row 7's codes) marks the set stale and reports `("deferred", True)`; any other probe failure reports not ready; the probe never calls the provider.

## D-575 — A presigned URL's window is floored to whole seconds

- **Touches:** D-561's proposed row (a presigned URL lasts at most until the signing set's `expires_at`).
- **Built:** `_url_lifetime` returned `min(expires_in, expires_at - now)` with the fraction kept, and `presign_expiry_seconds` in `S3Client` then rounds the window up, so 5.5 s left became a 6 s URL whose `expires_at` falls after the credentials'. The time left is now floored to whole seconds (`(expires_at - now) // timedelta(seconds=1)`), and with no whole second left the presign refuses with `core.storage.credentials_unavailable`, as an expired lease already did. A caller's own fractional window under the floor still rounds up, which stays within it because the floor is a whole number. Not addressed: the cut and `S3Client`'s returned `expires_at` read the clock separately, so on a real clock the reported expiry can pass the set's by the time between the two reads, when that exceeds the fraction the floor dropped (microseconds); the store refuses a request signed with expired credentials either way.
- **Evidence:** `tests/unit/test_forze_s3/test_deferred_client.py::TestPresign::test_a_url_ends_on_a_whole_second_before_its_credentials` (seen failing before: `_NOW + 6 s`, expected `_NOW + 5 s`) and `test_less_than_a_second_left_refuses_to_sign` (seen failing: no refusal). The fake's presign now rounds as `S3Client` does, through `presign_expiry_seconds`.
- **Class:** `discovery`, from a review of the PR: the rounding lives in `presign_expiry_seconds`, a shared helper the deferred client's cut runs before.
- **Proposed row:** D-561's new row, amended `ASSUMED` — `expires_in` is validated, then cut to the whole seconds the signing set has left; with less than one second left, or a lease past its set's expiry, the presign refuses with `core.storage.credentials_unavailable`.

## D-576 — Every scope binds a hold of its own

- **Touches:** row 9 (`ASSUMED`): a `client()` scope leases the live client and binds it for the whole adapter operation; D-556's row 9 addendum (a task a scope started keeps the client past the scope's exit).
- **Built:** a scope opened inside an open one, such as a task's `bound.client()` inside its parent's, took a lease on the parent's inner client but bound no hold, so it saw the parent's. Once the parent exited, its closed hold sent the task's next port call through `_acquire` to whichever set was live, while the task's scope was still open on the old one: one operation on two sets. `_use` now binds a new `_Hold` for every scope, a reused lease included, and closes and resets it on exit; the lease count is unchanged, so the old client stays open until the task's last use. The two branches of `_use` became one body.
- **Evidence:** `tests/unit/test_forze_s3/test_deferred_client.py::TestRotationScopes::test_a_scope_a_task_opens_inside_another_keeps_its_client_after_the_parent` (seen failing before: the task's call ran on the new set, `(old.calls, new.calls) == (0, 2)` against `(1, 1)`).
- **Class:** `spec-gap`, from a review of the PR: D-556 counted a nested scope's lease but not its binding; a scope that outlives its parent is knowable from row 9.
- **Proposed row:** 9 addendum `ASSUMED` — every scope, nested or not, binds its own lease for its life, so its calls stay on the client it entered after an enclosing scope exits.

## D-577 — A set is never leased at or past its `expires_at`

- **Touches:** row 7 (`ASSUMED`): expiry is `expires_at` within `refresh_margin`; row 8 (`ASSUMED`): stale credentials are never used again, the next call resolves anew or fails; row 6 (`ASSUMED`): the refusal code.
- **Built:** `_is_stale` tested only `expires_at - now < refresh_margin`, and `_acquire` leased whatever a resolution returned. A provider handing over a set that had already expired got the call leased on it, and with `refresh_margin=0` a cached set was leased at its exact `expires_at`. Now `_is_stale` also reports a set at or past `expires_at`, whatever the margin, and `_acquire` refuses a freshly resolved set at or past `expires_at` with `unavailable`, `core.storage.credentials_unavailable`, for the leader and every follower sharing the result. Decided: refuse rather than resolve again. A cached expired set already resolves anew (row 8's first branch); a set the provider has just handed over expired would only be handed over again, so resolving again in the same call would loop on the provider. The dead set stays `_live` but stale, so `health()` reports deferred and the next call asks the provider again; it is not closed at once, because retiring it would send every waiting follower into a resolution of its own.
- **Evidence:** `tests/unit/test_forze_s3/test_deferred_client.py::TestStaleness::test_a_set_handed_over_expired_refuses_and_touches_no_store[past0]` (at `expires_at`) and `[past1]` (one second past), both seen failing before (the call succeeded on the dead set); `test_a_cached_set_is_not_leased_at_its_expiry_with_no_margin` (seen failing before: one provider call, the call leased at the instant of expiry).
- **Class:** `spec-gap`, from a review of the PR: row 7 makes the margin the only expiry test, and a zero margin or a provider handing over a dead set is knowable at design time.
- **Proposed row:** 7 amendment `ASSUMED` — the margin is when to resolve early; no set is leased at or past its `expires_at`, whatever the margin, and one the provider hands over already expired refuses the call with `core.storage.credentials_unavailable`, as `None` does.

## D-578 — `credentials_unavailable` does not mean setup is missing

- **Touches:** row 6 (`ASSUMED`): `None` from the provider raises `unavailable`, code `core.storage.credentials_unavailable`.
- **Built:** the constant's docstring and the storage contract reference said the code means no credentials entered yet, and the docstring told a frontend it could key a setup screen on it. The code is also raised when a lease's set runs out before a presign (D-561), which consults no provider, and now when the provider hands over an expired set (D-577). The docstring, `pages/docs/reference/contracts/stores.md` and `pages/docs/integrations/s3.md` now name every cause and say the code alone cannot tell them apart, so a setup screen asks the app whether credentials were ever entered. The CHANGELOG entry ("with none, calls refuse with ...") describes the `None` case without claiming it is the only one, so it stays.
- **Evidence:** docs only; the causes the old text missed are pinned by `TestPresign::test_a_scope_that_outlived_its_set_refuses_to_sign`, `TestPresign::test_less_than_a_second_left_refuses_to_sign` and `TestStaleness::test_a_set_handed_over_expired_refuses_and_touches_no_store`, each raising the code without the provider returning `None`.
- **Class:** `drift`, from a review of the PR: row 6 ties the code to `None` from the provider, and the built client raises it on two more paths.
- **Proposed row:** 6 amendment `ASSUMED` — `core.storage.credentials_unavailable` means no usable credentials: the provider returned `None` or a set already expired, or a lease's set ran out before a presign. It does not by itself mean setup is missing. Accepted by the maintainer on 2026-12-05 as RFC 0097 row 25.

## D-579 — A caller never leases a set that went stale while it resolved

- **Touches:** row 8 (`ASSUMED`): stale credentials are never used again; D-550 and D-560 (an invalidation during a resolution makes its result stale).
- **Built:** a resolution invalidated while the provider ran or the client initialized came back marked stale, but `_acquire` checked only `retired` before leasing it, so the caller that started it, and every caller waiting on it, sent requests with the set the invalidation had revoked; only the next call resolved again. `_acquire` now leases a set only when it is neither retired nor stale, and otherwise loops, so those callers resolve again. Leases taken before the invalidation keep draining on the old set.
- **Evidence:** `tests/unit/test_forze_s3/test_deferred_client.py::TestStaleness::test_a_call_waiting_on_a_resolution_invalidated_meanwhile_runs_on_the_next_set` (during the provider and during `initialize`) failed before the change: one provider call, and the call ran on the first set.
- **Class:** `discovery`, from a review of the PR: D-560 moved where the invalidation is seen but left the lease after it unchecked.
- **Proposed row:** none — row 8 already requires it.

## D-599 — `close()` retires every set before it waits on any

- **Touches:** D-559 (a closed `DeferredS3Client` refuses calls) and D-573 (`close()` closes every inner client).
- **Built:** `close()` set `_closed` and then retired each set just before awaiting that set's `close()`. A caller already waiting on a resolution could wake during an earlier set's close, find the live set not yet retired, and lease it after shutdown had begun; `_acquire` checks `_closed` only before it waits. Every set is now retired before the first await, so that caller loops, finds the client closed, and refuses with `internal`.
- **Evidence:** `tests/unit/test_forze_s3/test_deferred_client.py::TestRotationScopes::test_a_caller_waking_while_close_drains_takes_no_lease` failed before the change: the waiting caller's call ran on the live set while `close()` waited on the draining one.
- **Class:** `discovery`, from a review of the PR: D-573 kept every close running but left the retirement inside the loop of awaits.
- **Proposed row:** none.

## D-600 — A nested call refuses once its scope's set has expired

- **Touches:** D-577 (no set is leased at or past its `expires_at`) and D-576 (every scope binds a hold of its own).
- **Built:** a call inside an open `client()` scope reused the scope's set without going through `_acquire`, so a scope that outlived its set's `expires_at` sent nested calls with dead credentials. The nested path now refuses with `core.storage.credentials_unavailable` when the set has expired. It does not switch sets inside the scope, and a set that is still valid is reused as before, including one an `invalidate()` has since marked stale.
- **Evidence:** `tests/unit/test_forze_s3/test_deferred_client.py::TestStaleness::test_a_nested_call_in_a_scope_past_its_sets_expiry_refuses` failed before the change: the nested call ran on the expired set.
- **Class:** `discovery`, from a review of the PR: D-577 checked expiry where a set is leased, and the nested path takes no lease of that kind.
- **Proposed row:** none — D-577's amendment to row 7 already requires it.

## D-601 — A store rejection during a refresh is not cleared by the same set

- **Touches:** row 8 (`ASSUMED`): stale credentials are never used again; D-579.
- **Built:** a refresh that found the provider returning the live set's credentials cleared the set's staleness unless an `invalidate()` had run meanwhile. A rejection recorded by another scope while the provider ran was cleared with it, so the refreshing caller leased the rejected set and its call failed. Rejections of the live set are now counted beside invalidations, and either one during the provider call leaves the returned set stale, so the caller resolves again. A rejection recorded before the refresh started still lets the same credentials be reused.
- **Evidence:** `tests/unit/test_forze_s3/test_deferred_client.py::TestStaleness::test_a_rejection_during_a_refresh_is_not_cleared_by_the_same_set` failed before the change: the refreshing call ran on the rejected set and failed.
- **Class:** `discovery`, from a review of the PR: D-579 checked staleness after a resolution, but the same-credentials path reset what a rejection had set.
- **Proposed row:** none — row 8 already requires it.

  itself stays in P2 (row 21).

# Unit 65 · RFC 0095 P2 — the other credential checks (#1074)

Branch `feat/source-limits-p2`, PR #1074. §5.6's P2 paragraph: the current-password check of a
password change, reauthentication with any factor, the TOTP confirmation and MFA verification
each run inside the limiter's attempt, around their existing lockout gate, on the identity plane
and, for the password change and reauthentication, on the mock, which has no TOTP or MFA port.
D-580's "none of them reserves anything from the limiter" ends here, as row 21 planned. Row 22's
ticket key, `OPEN` and left to P2 by D-486, is settled by D-585. D-498's test, TOTP still
counting on the unpaired principal key, lands here for the TOTP confirmation, a code re-check
and a code second factor. No `LOCKED` row was departed from.

Known limits, not built: a ticket's pair is fixed when it is begun, so a verification from
another address reserves from its own source but counts the lockout on the pair of the source
that passed the first factor. Wrong second factors count toward no backstop, as row 22 has it.
A `TotpAdapter`, `ReauthenticationAdapter`, `PasswordLifecycleAdapter` or `MfaAdapter` built by
hand with a limiter and no `client_address` limits nothing, as the orchestrator does (Unit 59).

**Drift count: 0.** Six entries, D-585 to D-590: three `spec-gap`, three `discovery`.

## D-585 — A ticket counts on its login's pair, in a field of its own, and the completing step resets and marks it

- **Touches:** row 22 (`OPEN`), §5.7 "MFA tickets", D-486 (superseded), RFC 0086 rows 68 and 75.
- **Built:** when `MfaAdapter.begin` runs with `lockout`, `source_limit`, a `lockout_key` and a
  client address, the ticket stores `pair_key`, `pair_lockout_key(lockout_key, source)`, beside
  its bare `lockout_key`, and no backstop key. Verification gates and counts on the pair, the
  principal key and the keys a password factor adds, so wrong second factors lock that login
  from that source, as wrong first factors from it would (RFC 0086 row 68). The step completing
  the login, in `verify` or inside `begin` when nothing further is asked, resets the pair and
  marks it familiar for `familiar_for` (row 75). The orchestrator on a route with a multi-factor
  policy (`completes_login=False`) no longer resets or marks the pair when the first factor
  passes, which D-486 did in the meantime. Events still carry the bare `lockout_key` as
  `login_digest`, `LOGIN_LOCKED` included. A ticket without `pair_key`, begun without an address
  or a limiter or before an upgrade, counts on the bare key as before.
- **Evidence:** `test_source_limit_wiring.py::test_wrong_second_factors_lock_the_login_from_their_source_alone`,
  `::test_the_completing_step_resets_the_ticket_pair_and_marks_it_familiar`,
  `::test_a_passed_first_factor_leaves_the_ticket_pair_to_the_completing_step` and
  `::test_a_login_completed_at_begin_resets_its_pair_and_marks_it_familiar`, red before the
  change; `test_authn_source_limit.py::TestPairKeys::test_mfa_first_factor_leaves_its_pair_to_the_completing_step`
  replaces D-486's test. Sabotage: the ticket counting on the bare key, completion leaving the
  pair unreset, completion marking nothing, a login completed in `begin` ignoring the pair, and
  the orchestrator marking at the first factor each failed one to three tests.
- **Class:** `spec-gap`: row 22 puts the pair in the ticket's existing first-factor field, which
  the events also read as `login_digest`; storing it there would have changed what a
  multi-factor login's `LOGIN_FAILED` and `LOGIN_LOCKED` carry, and their key would no longer
  match the same login's single-step events.
- **Proposed row:** replaces row 22's MFA clause, `ASSUMED` — an MFA ticket begun with
  `lockout`, `source_limit` and an address carries the first factor's pair key in `pair_key`,
  beside its bare `lockout_key`, and no backstop key. Second factors gate and count on the pair
  and the principal key; events carry the bare key. The step completing the login resets the
  pair and marks it familiar; a passed first factor under a multi-factor policy resets and marks
  nothing. A ticket without `pair_key` counts on the bare key.

## D-586 — A knowledge-factor error the lockout counts keeps its unit

- **Touches:** row 14 (`ASSUMED`), row 2 (`LOCKED`, kept).
- **Built:** every wrapped check calls `attempt.fail()` exactly where its lockout records a
  failure. For a password that is an `authentication`-kind error, as row 14 says. Reauthentication's
  password re-check and the password second factor check through `verify_knowledge`, which also
  counts an error that is neither `authentication` nor an outage (`infrastructure`, `timeout`)
  as a wrong secret, since an app's verifier may let a wrong secret escape as an exception. That
  error keeps its unit too. An outage gives it back.
- **Evidence:** `test_source_limit_wiring.py::test_a_knowledge_factor_error_counted_as_a_wrong_password_keeps_its_unit`
  (red before the change) and `::test_a_knowledge_factor_outage_gives_the_unit_back`, each for
  reauthentication and the password second factor. Removing `fail()` from either adapter's
  counting path failed seven tests.
- **Class:** `spec-gap`: row 14 names the kind and cites the lockout's rule as its reason; for
  a knowledge factor the lockout's rule is wider. Giving the unit back there would let one
  source call a verifier that throws on wrong secrets without limit while the account's lockout
  fills. Row 2 gives the unit back on a non-credential error; the knowledge factor's contract
  treats this error as a possible wrong secret, so it is read as a credential failure here. If
  the maintainer reads it as a non-credential error, the counting path needs one flag.
- **Proposed row:** amends row 14, `ASSUMED` — a check calls `fail()` exactly where its lockout
  counts a failure: an `authentication`-kind error, and for a knowledge factor any error but an
  outage; anything else gives the reservation back. Accepted by the maintainer on 2026-12-05 as RFC 0095 row 30.

## D-587 — `SOURCE_LIMITED` from a check beyond the login names its stage and principal

- **Touches:** row 19 (`ASSUMED`), D-489.
- **Built:** a refused P2 check emits `SOURCE_LIMITED` with `details["stage"]`
  (`password_change`, `reauthenticate`, `totp_confirmation` or `second_factor`) beside
  `details["source"]`, the `principal_id` of the caller, and a `login_digest` where the check
  has a lockout key of its own: the principal digest for reauthentication and the TOTP
  confirmation, the ticket's bare first-factor key for a second factor. The stages match the
  `stage` these checks' `LOGIN_FAILED` events already carry.
- **Evidence:** `test_source_limit_wiring.py::test_a_refused_check_emits_source_limited`, for
  every check and plane; with the helper emitting nothing, nine tests failed.
- **Class:** `spec-gap`: row 19 names the `source` detail only, and a login has no stage.
- **Proposed row:** none.

## D-588 — Each check's attempt starts after the lookups that check no credential

- **Touches:** row 13 (`ASSUMED`, kept), §5.6 "before any account work".
- **Built:** in every check the order is the source, then the lockout gate, then the check.
  The password change looks up the account and checks its eligibility first, so a principal
  without a password account is refused as before and reserves nothing. MFA verification loads
  the ticket first, so an unknown or spent ticket is refused without reserving, and the ticket
  names the principal and key the event carries. Reauthentication and the TOTP confirmation
  start the attempt first. `MfaPort.begin`, `challenge`, `begin_reauthentication` and
  `begin_enrolment` check no credential and are not wrapped. A TOTP enrolment completed as a
  second factor confirms through `complete_enrolment`, inside the verification's attempt, so it
  reserves once.
- **Evidence:** `test_source_limit_wiring.py::test_a_source_over_its_limit_is_refused_before_the_lockout_and_the_check`
  (no lockout key read, the credential unchecked) and
  `::test_a_lockout_refusal_gives_the_unit_back`, which records one unit held at each gate read,
  for every check and plane. Moving the TOTP confirmation's gate ahead of the attempt failed
  three tests.
- **Class:** `discovery`: §5.6's "before any account work" is written for a login, where the
  caller is unknown; in these checks the caller is the principal, and the lookups before the
  attempt read no lockout counter and disclose nothing to it.
- **Proposed row:** none.

## D-589 — The checks share one helper, and three names join the public exports

- **Touches:** §5.6, row 18.
- **Built:** `source_attempt(limit, client_address, events, *, principal_id, login_digest,
  details)` in `forze.application.integrations.authn`: an async context manager that admits
  everything without a limiter, reads the address per call, enters the limiter's attempt, and
  emits `SOURCE_LIMITED` when a source with an address is refused. The orchestrator's private
  copy now uses it. `pair_lockout_key` and `mark_familiar` are exported beside it, because the
  MFA adapter outside that package needs both. `TotpAdapter` gains `source_limit` and
  `client_address`; `ConfigurableTotpLifecycle` and `AuthnDepsModule` pass the module's one
  limiter and the address reader the logins use.
- **Evidence:** the orchestrator's source-limit tests (`test_authn_source_limit.py`, 36) pass on
  the helper; removing the source limit from the TOTP factory or from the module's TOTP routes
  failed five tests each.
- **Class:** `discovery`.
- **Proposed row:** none.

## D-590 — A passed check's lockout bookkeeping never undoes the check

- **Touches:** §5.7 "Success" and "MFA tickets", row 16 (`ASSUMED`, kept: a counter error at
  the gate still refuses), RFC 0086 row 75.
- **Built:** `settle_success(check)`, exported from `forze.application.integrations.authn`,
  wraps the bookkeeping a passed check runs: an `infrastructure` or `timeout` error is logged
  as one warning and swallowed, so the check stands and its keys keep their failures until
  their window ends; any other error propagates. Three paths use it:
  - `MfaAdapter._complete` resets the ticket's key or pair and marks the pair familiar after
    the ticket is spent and the factor used: a TOTP step, a recovery code, a TOTP credential or
    a passkey stored at enrolment. The reset predates this PR, and the familiar mark made it two
    writes. Before, an outage there raised in place of the login, and neither the ticket nor
    the factor could be presented again. `begin`'s immediate completion shares the method.
  - `MockPasswordLifecyclePort.change_password` reset its keys after it stored the new
    password.
  - `PasswordLifecycleAdapter.change_password` resets before it commits, so a retry worked
    there. It uses the helper too, so both planes answer an outage the same way.

  Left as it was, because a retry works:
  - Reauthentication's password re-check spends nothing before its reset.
  - Its TOTP and passkey re-checks spend the code's step or the ceremony, but run no success
    bookkeeping. A recovery code is refused and never spent.
  - The TOTP confirmation stores its credential and runs no success bookkeeping.
  - The login orchestrator's single-factor success spends nothing a retry needs: a password
    login can be repeated, and a passkey login is one new ceremony away.
- **Evidence:** the tests below failed before the fix, seven cases in all:
  - `test_mfa_adapter.py::TestCompletionOutage::test_an_outage_resetting_the_keys_still_completes_the_login`
    (TOTP, recovery code, TOTP enrolment);
  - `test_passkey_factors.py::test_an_outage_resetting_the_keys_still_completes_a_passkey_enrolment`;
  - `test_source_limit_wiring.py::test_an_outage_resetting_the_keys_still_changes_the_password`
    (identity and mock);
  - `::test_an_outage_marking_the_pair_familiar_still_completes_the_login`.

  Guards that passed before the fix: `::test_any_other_error_resetting_the_keys_propagates`
  (identity and mock) and its MFA twin. Sabotage: the helper swallowing nothing, swallowing
  every error or logging nothing, and each of the four writes moved outside it, failed one to
  seven tests each.
- **Class:** `discovery`, from a review of the PR.
- **Proposed row:** new, `ASSUMED` — a passed check's lockout bookkeeping (key resets, the
  familiar mark) is best-effort: an `infrastructure` or `timeout` error is logged once and the
  check stands; any other error propagates. A counter that is down still refuses at the gate.

---

# Unit 66 · RFC 0097 P3 — object storage in a local directory (#1082)

Branch `feat/localfs-storage`, PR #1082. §12's P3: §5.4, the battery seat, the crash cases and the
localfs page. None of P3's rows (16 to 24) was `OPEN`, so none is settled here. No `LOCKED` row
was departed from.

**Drift count: 1.** Seventeen entries, D-602 to D-618: fourteen `spec-gap`, two `discovery`,
one `drift`. The drift is row 18's shared lock for readers, dropped because `flock` let a stream of
readers hold off every writer (D-614). One `discovery` is a window the sweep rule leaves between a
writer creating its temp file and locking it (D-604); the other is a sweep that reaped files the
store never wrote (D-606). An independent review of the branch found both D-606 and D-614, and
a review of the PR found symlinks that led writes and the sweep out of the root (D-616) and
upload files whose directory entries were never fsynced (D-617), and a naive
`if_modified_since` that raised `TypeError` here and in the mock (D-618). Most
of the gaps are names and lifetimes for files the RFC implies but does not name: the lock file,
the temp files and the upload directory's contents. Seventy-one deliberate breaks, one per
behaviour, each failed a test: sixty-nine of `src/forze_localfs` and two of the mock's
conditional read. Eleven of them pin the failure and race paths a coverage run found no test
reached: a write that fails mid-way leaves nothing behind, a lock file replaced while a writer
waits is taken again, and a record whose blob is gone reads as a damaged store.

## D-602 — The lock file sits beside the record, and delete removes it

- **Touches:** row 17 (`LOCKED`): names the record and the blobs only; row 19 (`ASSUMED`): writes
  serialize per object on `flock`; §5.4 ("`fcntl.flock` over a lock file").
- **Built:** `<digest>.lock` beside the record, created `0600` by a writer or the sweep; readers
  never touch it (D-614), and a tag update or delete that finds none has no object. The record cannot be
  the lock, because `os.replace` swaps its inode; locking the `<hh>` directory would serialize every
  key sharing those two characters, not one object. Delete unlinks the lock file while holding it,
  so a deleted key leaves no file, and `_lock` checks after every `flock` that the path still names
  the inode it locked, taking the lock again on the file there now if not. The sweep unlinks the
  lock file of an object it finds with no record.
- **Evidence:** `tests/unit/test_forze_localfs/test_localfs_client.py::test_delete_leaves_no_file_behind`;
  `test_localfs_crash.py::test_two_processes_racing_a_conditional_overwrite_one_wins` (with the
  lock replaced by a descriptor on `/dev/null`, both processes won).
- **Class:** `spec-gap`: §5.4 names a lock file, and neither the section nor row 17 says where it
  lives or when it goes away.
- **Proposed row:** new, `ASSUMED` — beside an object's record, `<digest>.lock` is the file its
  writers and readers `flock`; delete unlinks it under the lock, and every locker re-checks the
  inode. An addition beside row 17's names, not a change to them.

## D-603 — Temp files are named after what they become

- **Touches:** row 17 (`LOCKED`); row 18 (`ASSUMED`): blob and record each land by temp file.
- **Built:** a blob's temp is `<digest>.<blob id>.tmp` and a record's `<digest>.json.<id>.tmp`,
  both in the object's directory, so the rename never crosses a directory. Ids are `uuid7` hex.
  Both are created `O_EXCL | O_NOFOLLOW`. The sweep reaps both kinds; a record temp is written only
  under the object's lock, so the sweep, which takes that lock before reaping, never reaps one a
  live writer is about to replace.
- **Evidence:** `test_localfs_client.py::test_the_sweep_reaps_only_orphans` (a blob temp and a
  record temp left behind are reaped, the live object kept).
- **Class:** `spec-gap`.
- **Proposed row:** fold into D-602's new row: `<name>.tmp` beside the record is a file still
  landing.

## D-604 — A writer checks its temp survived until its own `flock`

- **Touches:** row 18 (`ASSUMED`): a writer holds its blob's `flock` until the record commits, and
  the sweep reaps a file once it takes that lock without waiting and finds no record naming it.
- **Built:** a temp exists, unlocked, between its `O_CREAT` and its writer's `flock`. A sweep in
  that instant takes the free lock, finds no record naming the file and reaps it; the writer then
  streams into an unlinked inode and fails at the rename. After taking the lock the writer checks
  `st_nlink` and, at zero, closes the file and creates another.
- **Evidence:** `test_localfs_crash.py::test_a_temp_reaped_before_its_writer_locks_it_is_replaced`
  reaps the temp at the first `flock`; without the check the write fails with `FileNotFoundError`
  at the rename.
- **Class:** `discovery`: the rule is sound once a writer holds the lock, and the window before it
  shows only in the order of the system calls.
- **Proposed row:** 18 amendment `ASSUMED` — a writer that finds its temp unlinked once it holds the
  lock starts another.

## D-605 — The sweep waits on no lock

- **Touches:** row 18 (`ASSUMED`): the sweep takes the file's `flock` without waiting, then reads
  the record "under the object's lock".
- **Built:** the object's lock is taken without waiting too. An object another process is writing
  is skipped and left for the next startup, so startup never blocks on a write in flight.
- **Evidence:** `test_localfs_crash.py::test_a_sweep_skips_a_writer_parked_between_rename_and_record`,
  the `_land_record` cases: a writer parked holding the object's lock, and a sweep that returns at
  once, reaping nothing.
- **Class:** `spec-gap`: the row says how the file's lock is taken and not how the object's is.
- **Proposed row:** 18 amendment `ASSUMED` — the sweep takes the object's lock without waiting as
  well, and skips the object if it is held.

## D-606 — The sweep touches only files the store named

- **Touches:** row 18 (`ASSUMED`): "the startup sweep"; row 22 (`ASSUMED`): the root is any
  absolute, existing, writable directory.
- **Built:** `LocalFsClient.startup()`, run by `localfs_lifecycle_step`, checks the root, then
  sweeps and logs the count at `info`. The sweep first reaped every file under
  `<dir>/objects/<x>/` that was not a record or a lock file, and created a lock file beside each.
  A git checkout's loose objects (`.git/objects/<hh>/<38 hex>`) have that shape, so a root
  pointed at one lost them. It now walks only directories with a valid bucket name, and only
  files named `<digest>.<blob id>`, `<digest>.<blob id>.tmp` or `<digest>.json.<id>.tmp` in the
  `<hh>` directory their digest names. A file it cannot open is skipped rather than failing
  startup. Upload directories are left alone: an unfinished multipart upload is its caller's to
  complete or abort, as on S3, and nothing here expires it. A blob left by a write that failed
  without a crash, such as a full disk at the record, also waits for the next startup.
- **Evidence:** `test_localfs_client.py::test_the_sweep_touches_only_files_it_named` (a loose git
  object, another app's `media/objects/photos/holiday.jpg`, a non-bucket directory, a blob outside
  its digest's directory, a foreign name and an upload part all survive, and no lock file is
  created); restoring the old filter, or dropping the bucket-name or directory check, fails it.
  The review's reproduction deleted three git objects and a JPEG and left `git fsck` failing.
  `test_localfs_wiring.py::test_the_startup_step_checks_the_root_and_sweeps`.
- **Class:** `discovery`, from a review of the branch: the RFC's sweep rule says when a file may
  go, and is silent on which files it may consider at all.
- **Proposed row:** 18 amendment `ASSUMED` — the sweep considers only files with the store's own
  names, under bucket-named directories, in their digest's directory. 20 amendment `ASSUMED` — an
  abandoned upload stays until it is aborted; the sweep does not expire uploads.

## D-607 — The record holds the quoted ETag; `head` returns it bare

- **Touches:** row 23 (`ASSUMED`): ETag is the quoted SHA-256 of the stored bytes.
- **Built:** the record stores `"<sha256 hex>"`. `head_object` strips the quotes, as the S3 and GCS
  clients do, because `ObjectStorageHead.etag` is unquoted and the generated download routes add
  them back. Every comparison (`if_match` on writes and ranges, `if_none_match`) strips quotes on
  both sides.
- **Evidence:** `test_localfs_client.py::test_etag_is_the_quoted_sha256_of_the_bytes` and
  `test_the_etag_survives_a_multipart_write`.
- **Class:** `spec-gap`.
- **Proposed row:** 23 amendment `ASSUMED` — the record stores the quoted form; `head` returns it
  unquoted, as every client does.

## D-608 — The POSIX check sits in the client

- **Touches:** row 19 (`ASSUMED`): POSIX only, refused at wiring elsewhere.
- **Built:** `LocalFsClient` refuses to be built without `fcntl` (`configuration`,
  `localfs_posix_required`), and refuses a relative root (`localfs_root_invalid`). An app builds
  the client when it wires the module, so both surface at wiring. The import is guarded as in
  `forze_mock`'s persistence, so the package still imports elsewhere.
- **Evidence:** `test_localfs_client.py::test_a_platform_without_posix_locks_is_refused` (with
  `fcntl`'s absence simulated) and `test_the_root_must_be_absolute`.
- **Class:** `spec-gap`.
- **Proposed row:** none; row 19 holds.

## D-609 — Which refusal fires where

- **Touches:** row 20 (`ASSUMED`): presigning and upload sessions are refused by refusing a
  `direct_transfer=True` spec; §5.4: presign calls on the kernel raise `configuration`.
- **Built:** one factory class serves the query, command and upload-session keys, and each refuses
  a `direct_transfer=True` spec with `localfs_direct_transfer_unsupported`. A spec without the flag
  resolves on all three; its presign calls reach the client, which refuses with
  `localfs_presign_unsupported`, while `begin_upload`, `complete_upload` and `abort_upload` work.
- **Evidence:** `test_localfs_wiring.py::test_a_direct_transfer_spec_is_refused` (all three
  accessors), `test_localfs_client.py::test_presigned_urls_are_refused`; the battery's
  `check_aborting_an_upload_twice_is_a_no_op` runs a session on the command port.
- **Class:** `spec-gap`: the codes.
- **Proposed row:** 20 amendment `ASSUMED` — the two codes; a presign on a spec without the flag is
  refused when it is called.

## D-610 — The upload directory, and when content type binds

- **Touches:** row 20 (`ASSUMED`): the kernel implements the multipart primitives; §5.4: parts are
  files under `<bucket>/uploads/<upload id>/`.
- **Built:** the directory holds `upload.json` (`{"key": ...}`) and one file per part number,
  replaced when the part is sent again. The upload id is `uuid7` hex; an id of any other shape, or
  one opened for another key, answers `not_found`, so no id reaches a path. Content type and
  metadata bind at completion, as on GCS, which is where the shared adapter passes them. Completion
  concatenates the parts in part-number order into a new blob, commits it like any write, with
  `if_match` or `create_only`, and removes the directory. A part never sent fails with
  `validation`.
- **Evidence:** `test_localfs_client.py::test_multipart_sessions`,
  `test_the_etag_survives_a_multipart_write` (parts given out of order),
  `test_conditional_writes`.
- **Class:** `spec-gap`.
- **Proposed row:** 20 amendment `ASSUMED` — content type and metadata bind at completion.

## D-611 — Which of S3's bucket rules apply

- **Touches:** row 22 (`ASSUMED`): bucket names are checked against S3's bucket rules.
- **Built:** 3–63 characters from `a-z 0-9 . -`, a letter or digit at each end, no `..`, not an
  IPv4 address: the rules that bear on a directory name. S3's reserved prefixes and suffixes
  (`xn--`, `sthree-`, `-s3alias`, `--ol-s3`) are not checked. A static name is checked when
  `LocalFsStorageConfig` is built, a resolved one on every call, before either touches the
  filesystem (`localfs_bucket_name_invalid`).
- **Evidence:** `test_localfs_client.py::test_a_bucket_name_outside_the_rules_never_reaches_the_filesystem`.
- **Class:** `spec-gap`.
- **Proposed row:** 22 amendment `ASSUMED` — the subset above.

## D-612 — A failed file operation is `infrastructure`

- **Touches:** none; row 21 names the classes of a missing bucket and a missing object only.
- **Built:** any other `OSError` from a file operation is re-raised as `infrastructure`,
  `localfs_io_failed`, with the cause chained, as `forze_sqlite` does for its store.
- **Evidence:** `test_localfs_client.py::test_a_failed_file_operation_is_an_infrastructure_error`
  (a bucket made read-only).
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-613 — The shared adapter as it is, no settings model

- **Touches:** row 16 (`ASSUMED`): an `ObjectStorageClientPort` kernel under the shared adapter.
- **Built:** the factory returns `ObjectStorageAdapter` itself, with no subclass: content type
  comes from the file name, since `python-magic` is not standard library. The client takes only a
  root, so there is no settings model; the integrations index now counts four packages without
  one.
- **Evidence:** the storage battery through the module (`test_localfs_storage_conformance.py`),
  `test_localfs_client.py::test_wired_ports_round_trip`.
- **Class:** `spec-gap`.
- **Proposed row:** none.

## D-614 — Reads take no lock

- **Touches:** row 18 (`ASSUMED`): a reader reads the record and opens its blob under the shared
  lock; §5.4 ("the lock is held for that open only ... so a long upload never blocks reads").
- **Built:** first as the row says. Linux `flock` grants a new shared lock while an exclusive
  locker waits, so overlapping readers of one key held its overwrites, deletes and tag updates
  off: with 64 concurrent readers an overwrite took 5–7 s to land, and with 200 it had not landed
  after 10 s; each blocked writer also holds a worker thread. A read now takes no lock. It reads
  the record and opens the blob it names; if the blob is gone, an overwrite or delete committed in
  between, because a blob is unlinked only after its record is replaced or removed, so it reads
  the record again and opens the newer blob, or answers `not_found`. A record naming a missing
  blob it was not replaced from is a damaged store and fails with `localfs_io_failed`. Record
  replace and the old blob's unlink still run under the object's exclusive lock. `head`,
  `object_exists` and listing read records the same way; a listing carries each object's tags
  whether or not they were asked for, since they are in the record it already read.
- **Evidence:** `test_localfs_crash.py::test_a_read_does_not_wait_for_a_writer` (a read
  completes while the test holds the object's exclusive lock; with a shared lock taken first it
  is still waiting after 10 s); `test_readers_racing_overwrites_never_find_the_blob_missing`
  (without the re-read, a reader finds the blob gone within the test's 1.5 s run). The timings are the
  review's, on 16 cores.
- **Class:** `drift`, from a review of the branch: row 18 names the reader's shared lock, and
  the built store reads without it.
- **Proposed row:** 18 amendment `ASSUMED` — a reader takes no lock: it reads the record, opens
  the blob, and reads the record again if the blob is gone. Writers alone take the object's lock.

## D-615 — Files are the owner's alone, and new directories are durable

- **Touches:** row 18 (`ASSUMED`): blob and record land with a directory `fsync`.
- **Built:** directories are created `0700` and files `0600`, with `O_NOFOLLOW`, as in
  `forze_sqlite`. The root's own mode is the operator's. A directory the store creates (a bucket,
  `objects/`, `objects/<hh>/`, `uploads/`, an upload) is `fsync`ed into its parent, so the first
  object under a new `<hh>` survives a power loss as well as the rest.
- **Evidence:** `test_localfs_client.py::test_files_are_private_to_the_owner`. No test reaches
  the directory `fsync`, which only a power loss would show.
- **Class:** `spec-gap`; the directory `fsync` was raised by a review of the branch.
- **Proposed row:** none.

## D-616 — No symlink below the root

- **Touches:** row 17 (`LOCKED`): no key reaches outside the root; row 22 (`ASSUMED`): the root is
  an absolute, existing, writable directory; D-606.
- **Built:** a bucket was accepted by `is_dir()`, which follows symlinks, and `_mkdir` reused
  whatever already stood at a path. A symlink at `<bucket>`, `objects/`, `objects/<hh>/`,
  `uploads/` or an upload's directory therefore sent writes outside the root, and the sweep, which
  walked with `iterdir` and `glob`, reaped store-named files wherever such a link pointed. Every
  directory level below the root is now checked with `lstat` and refused unless it is a real
  directory: `configuration`, `localfs_not_a_directory`, on writes, reads, tag updates, deletes and
  uploads alike, and `_mkdir` refuses an existing symlink instead of reusing it. Records, blobs and
  parts open with `O_NOFOLLOW`, so a symlinked file fails with `localfs_io_failed` rather than
  serving another file's bytes. Listing and the sweep walk with `os.scandir` and never follow a
  link; a symlinked `<hh>` is skipped by both. The sweep also skips a directory it cannot read,
  as `glob` did, so another user's directory in a shared root cannot fail startup. A listing
  that meets one now fails with `localfs_io_failed`; `glob` skipped it and answered short. The
  root itself may be a symlink, which is how a store goes on another disk.
- **Evidence:** `test_localfs_client.py::test_a_symlinked_bucket_is_refused`,
  `test_a_symlinked_directory_inside_a_bucket_is_refused_on_write` (`objects`, `<hh>`, `uploads`),
  `test_reads_never_follow_a_symlink` and `test_the_sweep_never_descends_through_a_symlink` all
  failed before the change: the bucket was reported present, the writes landed in the link's
  target, the read returned the target's bytes, and the sweep reaped three files behind links.
  `test_every_call_refuses_a_directory_moved_behind_a_symlink` covers reads, tag updates,
  deletes, listings and every upload call at each level. `test_the_sweep_skips_what_it_cannot_read`
  passed on the `glob` walk and failed on the first `scandir` one, which raised
  `PermissionError`.
- **Class:** `spec-gap`, from a review of the PR: the RFC checks the root and is silent on what
  stands below it.
- **Proposed row:** 22 amendment `ASSUMED` — every directory below the root must be a real
  directory; a symlink there is refused with `configuration`. The root may be a symlink.

## D-617 — Every file lands the same way, upload files included

- **Touches:** row 18 (`ASSUMED`): blob and record land by temp file, `fsync`, rename, then a
  directory `fsync`; D-610 (the upload directory).
- **Built:** records landed that way, but an upload's `upload.json` was written in place, its
  bytes fsynced and its directory entry not, and a part was renamed into place with no directory
  `fsync`. A host crash after `create_multipart_upload` or `upload_multipart_part` returned could
  lose the upload or the part, and a manifest torn mid-write would have failed every
  `list_multipart_uploads` in the bucket with a JSON error. One helper now lands records,
  manifests and parts alike: a temp file beside the target, `fsync`, `os.replace`, then an
  `fsync` of the directory. Nothing else writes a file in place.
- **Evidence:** `test_localfs_crash.py::test_an_upload_and_its_parts_are_durable_once_acknowledged`
  records each directory `fsync` with the entries present at that moment; before the change no
  `fsync` of the upload's directory followed either the manifest or the part.
- **Class:** `spec-gap`, from a review of the PR: row 18 says how a blob and a record land, and
  D-610 added files that did not follow it.
- **Proposed row:** 20 amendment `ASSUMED` — an upload's manifest and parts land as a record does.

## D-618 — A naive `if_modified_since` is UTC

- **Touches:** the battery seat (§12's P3); the conditional download contract.
- **Built:** the localfs client and the mock compared the stored, aware modification time with
  the caller's `if_modified_since`, so a naive one raised `TypeError`. botocore stamps a naive
  header datetime as UTC (`parse_to_aware_datetime` sets `tzinfo=tzutc()`), and the GCS client's
  `_http_date` does the same, so both read it as UTC wall time. Localfs and the mock now do too,
  the port's docstring says so, and the shared battery pins it on every leg: the mock, localfs,
  S3 (RustFS and floci) and GCS.
- **Evidence:** `storage_conformance.py::check_a_naive_if_modified_since_reads_as_utc` failed on
  the mock and localfs legs with `TypeError: can't compare offset-naive and offset-aware
  datetimes`, and passed on S3 and GCS before any change.
- **Class:** `spec-gap`, from a review of the PR: the contract never said what a naive time
  means. The mock fix is user-facing, so it has a changelog entry.
- **Proposed row:** none; the port's docstring carries the rule.

## Close-out: `LOCKED` rows

- **Row 3, honored.** `LocalFsDepsModule` derives each storage's tier through
  `ObjectStorageDepsModule`, as S3 and GCS do. A localfs storage has no client of its own and the
  module's client is never routed, so no storage reaches `dedicated`:
  `test_localfs_wiring.py::test_a_dedicated_floor_is_refused`, and a `namespace` floor passes only
  with a bucket per tenant (`test_a_namespace_floor_needs_a_bucket_per_tenant`).
- **Row 17, honored.** Records are `<root>/<bucket>/objects/<hh>/<digest>.json` and blobs
  `<digest>.<blob id>` beside them, where `<digest>` is the SHA-256 of the key and the key is a
  record field. No key reaches a path component: `test_no_key_reaches_outside_the_bucket` writes
  `../../escape`, `/etc/passwd` and others and finds every file under `objects/`, and no symlink
  below the root is followed (D-616). The lock file and temp files (D-602, D-603) sit beside
  those names without changing them.
- **Row 24, honored.** P3 was built after P2 (#1070) shipped.
- **Rows 1 and 13** are not touched: a directory store has no credentials and no endpoint.

---

# Unit 68 · RFC 0099 P1 — the crypto call-site census (#1102)

Branch `feat/crypto-census`, PR #1102. This unit covers §12's P1:

- the census file (§5.1) and its gate (§5.2);
- the classification (§5.3, §5.4);
- the encryption-matrix columns (§5.5);
- the gate's tests (§6).

Nothing from P2 or P3 was built: no `forze crypto` group, no inventory, no CBOM and no
`CRYPTO_METRIC_LABELS`. Row 12 is P2's `OPEN` row, so it is not settled here. No `LOCKED` row was
departed from.

**Drift count: 3.** Fourteen entries, D-650 to D-663: ten `spec-gap`, three `drift` and one
`discovery`.

The three drifts are deliberate and do not change what the census can find:

- D-650: a trigger is any reference outside an annotation, not only a call or an attribute
  access. Exception classes count, so ten functions become sites only through the exceptions
  they catch.
- D-653: `algorithm` is required on every row, not only on security rows.
- D-662: the gate's fixtures are synthetic trees written to `tmp_path`, not fixture files under
  `tests/unit/`.

The `discovery` is §5.2's Socket.IO sentence. #1092 changed that code on the day the RFC was
verified (D-663).

The census has 174 rows across 85 files; the fact file had 145. Row by row:

- **One row per function.** The fact file counted logical constructions. Here a signer's sign,
  verify, JWK export and key load are separate rows, which takes `signature` from 7 to 31.
- **Ten rows found only through an exception** (D-650).
- **Ten provider-shape rows.**
- **Code added since the fact file:**
  - Kafka's TLS context;
  - the Inngest UUIDv5;
  - the routing fingerprints in Firestore, BigQuery and GCS;
  - the spec-inventory and operation-registry fingerprints;
  - idempotency's argument hash;
  - the snapshot fingerprint;
  - the tenancy fingerprints.

115 rows are security rows (the fact file had 76). 46 rows are protocol-fixed, 42 of them security
rows (the fact file had 37). 26 rows carry a finding.

**Deliberate breaks: 27.** In the final run, each one made a test fail.

- **23 hand mutants of the guard.** Each one disables one branch: a trigger kind, the from-import
  alias, skipping annotations, the Protocol exclusion, the same-module seam, the mock gate, stale,
  drifted, unclassified, a duplicate row, or one check of the malformed schema. The first sweep
  left three survivors: the `protocol_fixed` check, an unknown finding code and a duplicate row.
  Tests were added for all three, and the second sweep killed all 23.
- **One unclassified site planted in the real tree.** It was an untracked
  `src/forze/_c99_planted.py`, and it was removed afterwards.
- **Three edits to the real census:**
  - a dropped row;
  - a primitive changed to `hashlib.md5`;
  - a renamed function.

  Together these reported one stale row, one drifted row and two unclassified sites.

A coverage run measured branch coverage of the guard and of the shared walker at 100%.

## D-650 — A trigger is any reference outside an annotation

- **Touches:** row 5 (`ASSUMED`): triggers; §5.2 ("any call or attribute access that resolves
  to ...").
- **Built:**
  - Any `Name` or `Attribute` that resolves to a trigger counts, unless it sits in an annotation:
    an argument annotation, a return annotation, or the annotation of an annotated assignment.
  - A bare name from `from hmac import new` counts. So does `except InvalidTag:`, and so does a
    class passed as a value.
  - The walker resolves the longest attribute chain and stops there, so `jwt.exceptions.X` is one
    primitive, not three.
- **Evidence:**
  - Ten census rows hold only exception classes. `_KeyedCipher.open`, `SqliteCounter._open` and
    `_SqliteGateway._open` reach crypto through an object held in an attribute (a bound cipher,
    the keyring), and catching `InvalidTag` is the only trace the AST can see. The others are
    `PasswordService.verify_password_sync`, `AccessTokenService.verify_token`, `_check_times`,
    `PasswordService.password_needs_rehash`, `PrivateKeyJwtAuth.__attrs_post_init__`,
    `JwksKeyProvider.get_signing_key` and `_JwksClient.fetch_data`.
  - `test_crypto_census_guard.py::test_guard_resolves_scopes_seams_and_skips_annotations` pins
    the annotation skip. With argument annotations counted, two tests fail.
- **Class:** `drift`. §5.2 defines a trigger as a call or an attribute access, and the gate
  counts any reference. Every call and attribute access is still a trigger, so the change only
  widens the set.
- **Proposed row:** 5 amendment `ASSUMED`: a trigger is any reference outside a type annotation
  that resolves to a trigger name. Exception classes and bare from-imported names count.

## D-651 — How a site key is spelled

- **Touches:** row 4 (`ASSUMED`): `(path, enclosing qualname)`; §5.1's example comment.
- **Built:**
  - Module level is `<module>` (three rows).
  - A nested function is dotted, without `<locals>`. Two rows are nested this way:
    `SecretRotator._rotate._create` and
    `StructuredSecretRoutedTenantClientBase.ensure_access_fingerprint._fingerprint`.
  - A class body counts as the class, and so do its bases, its decorators and an attrs factory
    lambda.
- **Evidence:** `test_guard_resolves_scopes_seams_and_skips_annotations` (an attrs factory lands
  on `Cipher`; a nested call lands on `Cipher.seal.nonce`).
- **Class:** `spec-gap`. The RFC names a qualname but does not say how module level or a nested
  function is spelled.
- **Proposed row:** 4 amendment `ASSUMED`: module level is `<module>`, nested functions are
  dotted without `<locals>`, and a class's bases, decorators and attrs factories belong to the
  class.

## D-652 — A Protocol is not a provider, and a seam binds where it is defined

- **Touches:** row 5 (`ASSUMED`): provider classes by method shape, and forze's seams.
- **Built:**
  - A class with `Protocol` among its bases is skipped by the method-shape check. Otherwise
    every port declaration (`KeyManagementPort`, `SignerPort`) would become a provider row.
  - A seam called inside the module that defines it binds by its bare name. As a result,
    `secure_token_urlsafe` is a row, because it calls `secure_random_bytes`.
  - A seam counts only when its name resolves into `forze*`, a relative import or the same
    module. Another package's function with the same name does not count.
- **Evidence:** `test_guard_finds_a_provider_class_by_method_shape_alone` (a `Protocol` with both
  methods is not a site). With the exclusion removed, or with the same-module binding dropped,
  that test or the census test fails.
- **Class:** `spec-gap`.
- **Proposed row:** 5 amendment `ASSUMED`: a `Protocol` declaring a provider shape is a contract,
  not a provider. A seam binds where it is imported from forze or defined.

## D-653 — Every row names its algorithm

- **Touches:** row 3 (`ASSUMED`): malformed; §5.2 ("a missing `strength` or `algorithm` on a
  security purpose").
- **Built:** `algorithm` is required and must be non-empty on every row, fingerprint and pseudonym
  rows included. Strength follows §5.1 as written: required on security rows, and `"n/a"` on the
  others.
- **Evidence:** the blank-`algorithm` case of `test_guard_flags_every_other_malformed_row` (a
  fingerprint row with no algorithm is malformed).
- **Class:** `drift`. §5.2 requires the algorithm on security purposes only. The reason for
  requiring it everywhere: an incident query ("where is SHA-1?") must find fingerprint rows too.
- **Proposed row:** 3 amendment `ASSUMED`: `algorithm` is required on every row.

## D-654 — Three more ways a row is malformed

- **Touches:** row 3 (`ASSUMED`); §5.2's malformed list.
- **Built:** a row is also malformed when:
  - its `protocol` is set while `protocol_fixed` is false;
  - a second row has the same `(path, function)`;
  - it carries a key the schema does not name;
  - a field has the wrong type, or it lists no primitives.

  Each failure names the path, the function, the primitives and the file.
- **Evidence:** `test_guard_flags_every_other_malformed_row` (nine cases),
  `test_guard_flags_a_missing_field_and_a_second_row`. These were added after the first mutant
  sweep showed that the `protocol_fixed`, finding-code and duplicate-row checks could be removed
  with no test failing.
- **Class:** `spec-gap`.
- **Proposed row:** 3 amendment `ASSUMED`: the conditions above are malformed.

## D-655 — A function with two purposes takes the one the RFC names

- **Touches:** row 7 (`ASSUMED`): token-hash cache keys are `commitment` with
  `verification-substitute`.
- **Built:** `AccessTokenService._decode` keys its cache by `SHA-256(token)` and also runs
  `jwt.decode`. It is one site, so it has one row: `commitment` + `verification-substitute`, as
  row 7 names it. Its note records that a cache hit stands in for the signature check.
- **Evidence:** the `AccessTokenService._decode` row in `tests/unit/crypto_census.toml`.
- **Class:** `spec-gap`. A site is a function (§5.1), and the RFC does not say which purpose a
  function serving two purposes takes.
- **Proposed row:** new `ASSUMED`: a function serving two purposes takes the purpose a row of
  this RFC names for it, or else its security-relevant one. The other purpose goes in `note`.

## D-656 — WebSocket framing is `transport`

- **Touches:** row 6 (`ASSUMED`): the purposes.
- **Built:** `forze_load`'s RFC 6455 client handles three things: the frame mask, the
  `Sec-WebSocket-Key` nonce, and the SHA-1 `Sec-WebSocket-Accept` check. They are
  `WebSocket._send`, `ws_connect` and `accept_for`. All three are `transport`, protocol-fixed
  under `RFC 6455`. None of the five non-security classes fits, and neither does any other
  `CryptoPurpose`.
- **Evidence:** the three rows. `protocol = "RFC 6455"` exempts them from preset hash targets
  (row 7).
- **Class:** `spec-gap`.
- **Proposed row:** new `ASSUMED`: the handshake and framing of a protocol forze speaks as a
  client are `transport`, protocol-fixed.

## D-657 — Minted key material takes the purpose of the key

- **Touches:** row 6 (`ASSUMED`): a nonce is classified under the purpose it serves; §5.1.
- **Built:** a site that draws random bytes as a key takes the purpose that key serves:
  - `PassphraseKeyFile.create` and `add_key` mint master keys, so they are `key_wrap`;
  - `SealedFile._probe` mints the SQLite file key, so it is `deterministic`.

  The fact file's "random secret or key material" bucket is gone, like its nonce bucket.
- **Evidence:** those rows.
- **Class:** `spec-gap`. §5.1 rules on nonces, IVs, salts and challenges, but not on key material.
- **Proposed row:** 6 amendment `ASSUMED`: minted key material is classified under the purpose of
  the key.

## D-658 — `unused-seam` sits on the provider row

- **Touches:** §5.4's `unused-seam` (Vault `transit_rewrap`).
- **Built:** `transit_rewrap` makes an HTTP call and contains no trigger, so it has no row of its
  own. The finding is recorded on the `VaultTransitKeyManagement` provider-shape row, and the note
  names the method.
- **Evidence:** that row.
- **Class:** `spec-gap`. §5.4 names a finding for a site the gate cannot see.
- **Proposed row:** new `ASSUMED`: a finding on code with no trigger attaches to the nearest row
  that covers it, usually the provider-shape row, and the note names the code.

## D-659 — Lockout keys: pseudonym over an identifier, fingerprint over a digest

- **Touches:** row 7 (`ASSUMED`): "Pseudonyms are `pseudonym`".
- **Built:**
  - A lockout or audit key hashed from a raw login, email or IP is `pseudonym`.
  - A pair or backstop key built over digests that already exist is `fingerprint`.

  There are five `pseudonym` rows.
- **Evidence:** `login_digest`, `principal_digest`, `credential_digest`, `webauthn_lockout_key`
  and `SourceLimiter.source` are `pseudonym`. `pair_lockout_key` and `backstop_lockout_key` are
  `fingerprint`.
- **Class:** `spec-gap`.
- **Proposed row:** 7 amendment `ASSUMED`: a digest of a guessable identifier is `pseudonym`, and
  a digest over digests is `fingerprint`.

## D-660 — The matrix's cells cite a construction, not a census row

- **Touches:** row 10 (`ASSUMED`); §5.5 ("each cell is verified against the census row it
  cites").
- **Built:**
  - Each **Primitive and strength** cell links to a row of a new **Constructions** table: envelope
    AEAD, chunked envelope AEAD, field SIV, SQLite refs, cursor cipher, key wrap. Each
    construction was checked against its census rows (`AesGcmAead.*`, `ChaCha20Poly1305Aead.*`,
    `DeterministicFieldCipher.*`, `id_ref` / `ref_id` / `token_ref`, `CursorTokenCipher`,
    `LocalKeyManagement.*`) and against the source.
  - The page names no census row, because the docs skill keeps test files off reader pages. The
    census section names the file once, as its subject.
  - Chunked AEAD and `ArchiveSealer` have no rows of their own: they reach crypto through the
    `Aead` and `KeyManagementPort` seams. Their cells were checked against the primitive rows and
    the module docstrings.
- **Evidence:** the page; `zensical build` renders `#constructions` with 30 links to it.
- **Class:** `spec-gap`. "the census row it cites" assumes the page can carry a citation, and a
  reader page cannot.
- **Proposed row:** 10 amendment `ASSUMED`: a cell cites a construction on the page, and the
  construction is verified against census rows that the PR lists.

## D-661 — The sealed-by-default table gets the columns too

- **Touches:** row 10 (`ASSUMED`); §5.5 (the field-level and whole-payload tables only).
- **Built:**
  - The **Sealed by default** table also gains Purpose, Primitive and strength, and Evidence.
    Evidence is `configured` throughout.
  - Reconciling the page against the census added three surfaces:
    - **Portable archives:** one data key per archive, wrapped by the KMS, with `FZEc` chunks.
    - **Cursor tokens:** AES-256-GCM under a SHA-256-derived key from a static secret.
    - **`PassphraseKeyFile`:** Argon2id and AES-256-GCM, added in the KMS notes.
  - The intro's "every ciphertext is an `EncryptedEnvelope`" now names searchable fields and
    cursor tokens as the exceptions.
  - A bullet places storage server-side encryption as the backend's own work.
- **Evidence:** the page. The SIV, cursor and key-file figures were read from `deterministic.py`
  (`_DERIVED_KEY_BYTES = 64`, `_MIN_ROOT_BYTES = 32`), `cursor_token.py` and `key_file.py`
  (`memory_kib = 256 * 1024`).
- **Class:** `spec-gap`. The sealed-by-default table was on the page when §5.5 was written, and
  §5.5 does not mention it.
- **Proposed row:** 10 amendment `ASSUMED`: every table of encrypted surfaces carries the three
  columns.

## D-662 — Fixtures are synthetic trees in `tmp_path`

- **Touches:** §6 ("Fixture files under `tests/unit/` exercise each failure mode").
- **Built:**
  - Each test writes a small `src/` tree into `tmp_path` and runs the same `scan_sites` and
    `census_problems` the real test runs. This is how `test_determinism_guard.py` drives its
    guard.
  - No fixture file is checked in. A checked-in fixture under `tests/unit/` would be Python that
    collection and other guards would walk.
  - The planted-site run used an untracked file in the real `src/`, which was removed afterwards.
- **Evidence:** twelve fixture tests (twenty cases after parametrization) cover every failure
  mode §6 lists: the `import hashlib as h` alias, the `from hmac import new` alias, a stale row,
  drifted primitives, an unknown purpose, a security row without strength, a provider found by
  shape, and the mock gate. They assert the documented messages.
- **Class:** `drift`. §6 names fixture files, and the gate's fixtures are generated.
- **Proposed row:** none. §6's list of cases holds; only their form differs.

## D-663 — The Socket.IO credential key goes through `secret_dedup_fingerprint`

- **Touches:** §5.2 ("The Socket.IO credential key reaches SHA-256 only through
  `stable_payload_fingerprint`"); §5.3; row 7 (`ASSUMED`).
- **Built:** `_credential_key` calls `secret_dedup_fingerprint` (scrypt, 64-byte output). The
  change came in #1092, which merged on 2026-12-05, the day the RFC was verified. The row is
  `commitment` + `verification-substitute`, as row 7 says.
- **Evidence:** the `_credential_key` row; `src/forze_socketio/connection.py` imports
  `secret_dedup_fingerprint`.
- **Class:** `discovery`. The code moved on the day the RFC's facts were taken.
- **Proposed row:** none. Row 7's classification holds, and only §5.2's sentence is stale.

## Fact-file rows that became deployment facts

| Fact-file rows | What | Where it went |
|---|---|---|
| 110 | Vault Transit key type, chosen when the key is provisioned | Deployment fact; no census row |
| 143, 144 | S3 SSE-S3 / SSE-KMS (`S3StorageConfig.sse`), GCS CMEK (`GCSStorageConfig.kms_key_name`) | Deployment fact; the matrix's server-side encryption bullet, which says it does not count toward `required_encryption` |
| 4, 6, 7, 38, 134, 138, 139 | Entropy, jitter, seeded `random` | The determinism guard, not the census |
| 16, 17, 35–37, 43, 62, 78, 83, 88, 133, 145 | base64 and other encodings | No crypto, no row |
| 51 | TOTP secrets sealed by the keyring | The matrix's sealed-by-default TOTP row |
| 55 | Asymmetric signing | The `LocalAsymmetricSigner` provider-shape row and `_asymmetric_algorithm` |
| 82 | `import jwt` availability probe | An import alone; no row |
| 101, 103–106 | KMS adapters | Provider-shape rows, `no-provider-context` where it applies |
| 107 | Vault Transit signing | The provider row and `VaultClient._transit_sign_sync` |
| 109 | Vault `transit_rewrap` | `unused-seam` on the Vault provider row (D-658) |
| 85 (`verify_file`) | Portability file check | The `file_sha256` row |
| 120 | The open paths | The `_open` rows (D-650) |

## Close-out: `LOCKED` rows

- **Row 1, honored.**
  - The census is `tests/unit/crypto_census.toml`. It is checked in and test-side.
  - The wheel's `packages` list in `pyproject.toml` names only `src/` packages, so the census
    never reaches an installed environment. The sdist includes `tests/`, as it did before.
  - Nothing in `src/` reads the census.
  - No inventory exists yet; P2 builds it from composition alone.
- **Row 2, not reached and not departed from.**
  - P1 builds no inventory, no CBOM and no crypto metric label.
  - The census rows describe code, never a deployment: no row holds a secret, a key id, a
    ciphertext or a tenant id. Every value is a path, a qualname, a primitive name or a
    hand-written classification.
