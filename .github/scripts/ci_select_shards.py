#!/usr/bin/env python3
"""Pick the CI test shards a pull request can affect, and run all of them when unsure.

Every shard that cannot see a change still costs a runner, its containers and its share of
the queue. This script reads the paths the ``code`` filter matched and keeps only the shards
whose code those paths can reach. It is fail-safe: anything it cannot place runs the whole
matrix.

**Full matrix** when any of these holds:

- ``force_full``, a ``push`` (every merge to main runs everything, the safety net for an
  edge this script misses), ``workflow_dispatch`` or ``workflow_call``;
- the pull request carries the ``ci-full`` label, read through the API at run time so that
  "Re-run all jobs" after adding it takes effect;
- a changed path no rule below can place: core ``src/forze/``, ``tests/support/``, a
  ``conftest.py`` or ``__init__.py`` above a shard directory, ``pyproject.toml``,
  ``uv.lock``, ``.python-version``, ``ci.yml``, ``.github/scripts/``, a ``src/`` path outside
  a known package, or any other path the ``code`` filter matched that is not listed below.

**Partial** otherwise. ``unit`` always runs, and:

- ``src/forze_<x>/`` selects every shard whose import closure contains ``forze_<x>``;
- a file inside a shard's directory selects that shard; ``examples/`` selects ``examples``;
- any ``.py`` file under ``tests/``, ``examples/`` or ``tools/`` also selects every shard
  whose import closure reaches that file, since shards import each other's fixtures and a
  few helpers under ``tests/unit``;
- ``CONTRIBUTING.md``, the gitmoji skill, ``skills/`` and ``tools/`` feed ``just quality``
  and the ``unit`` guards over them; they add no shard of their own.

The import closure is derived from the source, never written down. Every ``.py`` file in a
shard's directory, and in the conftests pytest loads above it, is parsed for imports of
first-party packages and of modules under ``tests/``, ``examples/`` and ``tools/``, including
imports inside functions and dotted string references (``mock.patch`` targets,
``importlib.import_module`` arguments, ``"tests.support.x:attr"`` specs). Those modules are
parsed the same way, and the package set is then closed over ``src/``'s own package graph.

Outputs (``$GITHUB_OUTPUT``): ``shards`` (the matrix ``include`` list as JSON), ``scope``
(``full``, ``partial`` or ``none``) and ``packages`` (comma-separated: the packages every
shard that imports them ran, so their coverage floors still hold on a partial run).

Usage, from the repository root::

    uv run --no-project python .github/scripts/ci_select_shards.py   # CI: reads the env below
    uv run --no-project python .github/scripts/ci_select_shards.py src/forze_redis/x.py

CI environment: ``GITHUB_EVENT_NAME``, ``FORCE_FULL``, ``CODE`` (the ``code`` filter's
result), ``CODE_FILES`` (its matched paths as a JSON list), ``PR_NUMBER`` and
``GITHUB_REPOSITORY``.
"""

from __future__ import annotations

import ast
import functools
import json
import os
import re
import subprocess  # nosec B404 — fixed argv, no shell: reads the PR's labels through `gh`
import sys
import warnings
from dataclasses import dataclass
from pathlib import Path

# ----------------------- #

SHARDS: dict[str, str] = {
    "unit": "tests/unit",
    "core": "tests/integration/test_forze",
    "authn": "tests/integration/test_forze_authn",
    "authz": "tests/integration/test_forze_authz",
    "bigquery": "tests/integration/test_forze_bigquery",
    "clickhouse": "tests/integration/test_forze_clickhouse",
    "duckdb": "tests/integration/test_forze_duckdb",
    "examples": "tests/integration/test_examples",
    "fastapi": "tests/integration/test_forze_fastapi",
    "firestore": "tests/integration/test_forze_firestore",
    "gcs": "tests/integration/test_forze_gcs",
    "inference": "tests/integration/test_forze_inference",
    "inngest": "tests/integration/test_forze_inngest_integration",
    "kafka": "tests/integration/test_forze_kafka",
    "kms": "tests/integration/test_forze_kms",
    "load": "tests/integration/test_forze_load",
    "meilisearch": "tests/integration/test_forze_meilisearch",
    "mock": "tests/integration/test_forze_mock",
    "mongo": "tests/integration/test_forze_mongo",
    "neo4j": "tests/integration/test_forze_neo4j",
    "portability": "tests/integration/test_portability",
    "postgres": "tests/integration/test_forze_postgres",
    "rabbitmq": "tests/integration/test_forze_rabbitmq",
    "redis": "tests/integration/test_forze_redis",
    "s3": "tests/integration/test_forze_s3",
    "sandbox": "tests/integration/test_forze_sandbox",
    "sqs": "tests/integration/test_forze_sqs",
    "temporal": "tests/integration/test_forze_temporal_integration",
    "vault": "tests/integration/test_forze_vault",
}
"""Every CI test shard: name → the directory it runs. The one copy of the list.

The workflow's test matrix is this script's ``shards`` output, and
``tests/unit/test_ci_matrix_guard.py`` checks every integration directory is here or
exempted with a reason.
"""

EXTRA_ROOTS: dict[str, tuple[str, ...]] = {"examples": ("examples",)}
"""Directories a shard runs beyond its own: the examples suite exercises ``examples/``."""

FULL_LABEL = "ci-full"

_CORE = "forze"
_UNIT = "unit"

_FULL_FILES = frozenset(
    {"pyproject.toml", "uv.lock", ".python-version", ".github/workflows/ci.yml"}
)
_FULL_PREFIXES = ("src/forze/", "tests/support/", ".github/scripts/")
_ABOVE_SHARD_FILES = frozenset({"conftest.py", "__init__.py"})

_UNIT_ONLY_FILES = frozenset({"CONTRIBUTING.md"})
_UNIT_ONLY_PREFIXES = (
    # `.claude/skills` is a symlink to `.agents/skills`; git records the edit under the latter.
    ".claude/skills/gitmoji-conventional/",
    ".agents/skills/gitmoji-conventional/",
    "skills/",
    "tools/",
)

_REPO_PACKAGES = ("tests", "examples", "tools")
"""Top-level directories importable from the repository root, whose modules are tracked by file."""

_DOTTED = re.compile(r"[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)*")


# ....................... #


@dataclass(frozen=True)
class Closure:
    """What one shard can reach: first-party packages, and repository files by path."""

    packages: frozenset[str]
    files: frozenset[str]


@dataclass(frozen=True)
class Selection:
    scope: str
    """``full``, ``partial``, or ``none`` when no code changed."""

    reason: str
    shards: tuple[str, ...]
    packages: tuple[str, ...]

    def include(self) -> list[dict[str, str]]:
        return [{"name": name, "path": SHARDS[name]} for name in self.shards]


# ----------------------- #
# Import graph


@functools.cache
def _known_packages(repo: Path) -> frozenset[str]:
    """Top-level ``forze*`` packages under ``src/``, core included."""

    return frozenset(
        entry.name
        for entry in (repo / "src").iterdir()
        if entry.name.startswith(_CORE) and (entry / "__init__.py").is_file()
    )


def _module_prefix(path: Path, repo: Path) -> list[str]:
    """The dotted package a file belongs to, as parts: what a relative import counts from."""

    relative = path.relative_to(repo).parent.parts

    return list(relative[1:] if relative[:1] == ("src",) else relative)


def _referenced_names(path: Path, repo: Path) -> set[str]:
    """Every dotted name a file imports or spells as a string, absolute."""

    with warnings.catch_warnings():
        # Parsing is not compiling for use: an invalid escape in someone's docstring is noise.
        warnings.simplefilter("ignore", SyntaxWarning)
        tree = ast.parse(path.read_bytes(), filename=str(path))
    names: set[str] = set()

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names.update(alias.name for alias in node.names)

        elif isinstance(node, ast.ImportFrom):
            if node.level:
                prefix = _module_prefix(path, repo)
                base = prefix[: len(prefix) - node.level + 1]
                module = ".".join([*base, *([node.module] if node.module else [])])
            else:
                module = node.module or ""

            if module:
                names.add(module)
                names.update(f"{module}.{alias.name}" for alias in node.names)

        elif isinstance(node, ast.Constant) and isinstance(node.value, str):
            # `mock.patch("forze_x.y")`, `import_module("forze_x.z")`, `"tests.support.m:attr"`.
            # A bare name is too ambiguous to count (`"forze_kits"` is also a logger name);
            # a dotted path or a `module:attr` spec is a module reference.
            candidate, colon, _ = node.value.partition(":")

            if _DOTTED.fullmatch(candidate) and ("." in candidate or colon):
                names.add(candidate)

    return names


def _resolve_file(name: str, repo: Path) -> Path | None:
    """The repository file a dotted name under tests/examples/tools lives in, if any.

    Tries the longest prefix first, so ``tests.support.m.attr`` resolves to the module.
    """

    parts = name.split(".")

    for length in range(len(parts), 1, -1):
        base = repo.joinpath(*parts[:length])

        for candidate in (base.with_suffix(".py"), base / "__init__.py"):
            if candidate.is_file():
                return candidate

    return None


@functools.cache
def _scan(path: Path, repo: Path, known: frozenset[str]) -> tuple[frozenset[str], frozenset[Path]]:
    """First-party packages and repository files one file references."""

    packages: set[str] = set()
    files: set[Path] = set()

    for name in _referenced_names(path, repo):
        top = name.split(".", 1)[0]

        if top in known:
            packages.add(top)
        elif top in _REPO_PACKAGES and "." in name:
            resolved = _resolve_file(name, repo)

            if resolved is not None:
                files.add(resolved)

    return frozenset(packages), frozenset(files)


def _package_graph(repo: Path, known: frozenset[str]) -> dict[str, frozenset[str]]:
    """Package → the first-party packages its own source references."""

    graph: dict[str, frozenset[str]] = {}

    for package in sorted(known):
        referenced: set[str] = set()

        for source in sorted((repo / "src" / package).rglob("*.py")):
            referenced |= _scan(source, repo, known)[0]

        graph[package] = frozenset(referenced - {package})

    return graph


def _roots(shard: str, repo: Path) -> list[Path]:
    """The files a shard's pytest run loads before following any import."""

    directory = repo / SHARDS[shard]
    roots = sorted(directory.rglob("*.py"))

    for extra in EXTRA_ROOTS.get(shard, ()):
        roots += sorted((repo / extra).rglob("*.py"))

    # pytest imports every conftest between the rootdir and the tests it collects.
    for parent in directory.relative_to(repo).parents:
        roots += [
            repo / parent / name
            for name in sorted(_ABOVE_SHARD_FILES)
            if (repo / parent / name).is_file()
        ]

    return roots


@functools.cache
def closures(repo: Path) -> dict[str, Closure]:
    """Every shard's import closure, read from the tree at ``repo``."""

    known = _known_packages(repo)
    graph = _package_graph(repo, known)
    result: dict[str, Closure] = {}

    for shard in SHARDS:
        pending = _roots(shard, repo)
        seen: set[Path] = set(pending)
        packages: set[str] = set()

        while pending:
            found_packages, found_files = _scan(pending.pop(), repo, known)
            packages |= found_packages

            for file in found_files - seen:
                seen.add(file)
                pending.append(file)

        frontier = list(packages)

        while frontier:
            for dependency in graph.get(frontier.pop(), frozenset()) - packages:
                packages.add(dependency)
                frontier.append(dependency)

        result[shard] = Closure(
            packages=frozenset(packages),
            files=frozenset(path.relative_to(repo).as_posix() for path in seen),
        )

    return result


# ----------------------- #
# Path rules


def _above_shard_dirs() -> frozenset[str]:
    """Every directory strictly above a shard directory, as ``""`` for the repository root."""

    return frozenset(
        "" if str(parent) == "." else parent.as_posix()
        for path in SHARDS.values()
        for parent in Path(path).parents
    )


def _full_trigger(path: str, known: frozenset[str]) -> str | None:
    """Why this path forces the full matrix, or ``None`` when a narrower rule may place it."""

    if path in _FULL_FILES or path.startswith(_FULL_PREFIXES):
        return f"{path} can affect every shard"

    parent, _, name = path.rpartition("/")

    if name in _ABOVE_SHARD_FILES and parent in _above_shard_dirs():
        return f"{path} is loaded by every shard below it"

    if path.startswith("src/"):
        package = path.split("/")[1]

        if package not in known or package == _CORE:
            return f"{path} is not in a known package"

    return None


def _owners(path: str) -> set[str] | None:
    """The shards a path belongs to by location, or ``None`` when no partial rule places it."""

    owners = {name for name, directory in SHARDS.items() if path.startswith(f"{directory}/")}

    if path.startswith("examples/"):
        owners.add("examples")

    if owners or path in _UNIT_ONLY_FILES or path.startswith(_UNIT_ONLY_PREFIXES):
        return owners

    # A module outside every shard directory (`tests/integration/_helpers.py`, `tests/perf/`):
    # the shards that import it are found by the closure, and `unit` always runs.
    if path.startswith("tests/") and path.endswith(".py"):
        return owners

    return None


def classify(path: str, repo: Path) -> set[str] | str:
    """The shards one changed path selects, or the reason it forces the full matrix."""

    known = _known_packages(repo)
    trigger = _full_trigger(path, known)

    if trigger is not None:
        return trigger

    shards = closures(repo)

    if path.startswith("src/"):
        package = path.split("/")[1]

        return {_UNIT} | {name for name, closure in shards.items() if package in closure.packages}

    owners = _owners(path)

    if owners is None:
        return f"{path} matches no partial rule"

    return {_UNIT} | owners | {name for name, closure in shards.items() if path in closure.files}


def _complete_packages(selected: set[str], repo: Path) -> tuple[str, ...]:
    """Packages every shard that imports them ran: their coverage is the full run's."""

    shards = closures(repo)

    return tuple(
        sorted(
            package
            for package in _known_packages(repo)
            if all(
                name in selected for name, closure in shards.items() if package in closure.packages
            )
        )
    )


def select(
    *,
    event: str,
    force_full: bool,
    labels: frozenset[str],
    code: bool,
    paths: list[str] | None,
    repo: Path,
) -> Selection:
    """Decide the shards for one run. ``paths`` is ``None`` when the list is unavailable."""

    every = tuple(SHARDS)
    packages = tuple(sorted(_known_packages(repo)))

    def full(reason: str) -> Selection:
        return Selection(scope="full", reason=reason, shards=every, packages=packages)

    if force_full:
        return full("force_full was set")

    if not code:
        return Selection(scope="none", reason="no code changed", shards=(), packages=())

    if event != "pull_request":
        return full(f"a {event or 'non-pull-request'} event always runs everything")

    if FULL_LABEL in labels:
        return full(f"the pull request carries the {FULL_LABEL} label")

    if not paths:
        return full("the changed-file list is unavailable")

    try:
        closures(repo)
    except SyntaxError as error:
        return full(f"{error.filename} does not parse, so its imports cannot be read")

    selected: set[str] = set()

    for path in sorted(set(paths)):
        result = classify(path, repo)

        if isinstance(result, str):
            return full(result)

        selected |= result

    if selected == set(every):
        return full(f"{len(paths)} changed path(s) reach every shard")

    return Selection(
        scope="partial",
        reason=f"{len(set(paths))} changed path(s) classified",
        shards=tuple(name for name in every if name in selected),
        packages=_complete_packages(selected, repo),
    )


# ----------------------- #
# CI wiring


def _pr_labels(number: str, repository: str) -> frozenset[str]:
    """The pull request's labels as they are now, not as the triggering event saw them."""

    output = subprocess.run(  # nosec B603 B607 — fixed argv; the caller validated both values
        ["gh", "api", f"repos/{repository}/pulls/{number}", "--jq", ".labels[].name"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout

    return frozenset(line.strip() for line in output.splitlines() if line.strip())


def _summary(selection: Selection) -> str:
    shards = ", ".join(f"`{name}`" for name in selection.shards) or "none"

    return (
        "### Test shard selection\n\n"
        f"- **Scope:** {selection.scope}\n"
        f"- **Reason:** {selection.reason}\n"
        f"- **Shards ({len(selection.shards)} of {len(SHARDS)}):** {shards}\n"
    )


def _from_environment(repo: Path) -> Selection:
    event = os.environ.get("GITHUB_EVENT_NAME", "")
    force_full = os.environ.get("FORCE_FULL") == "true"
    code = os.environ.get("CODE") == "true"
    labels: frozenset[str] = frozenset()

    if event == "pull_request" and code and not force_full:
        number = os.environ.get("PR_NUMBER", "")
        repository = os.environ.get("GITHUB_REPOSITORY", "")

        try:
            if not number.isdigit() or not re.fullmatch(r"[\w.-]+/[\w.-]+", repository):
                raise ValueError(f"unusable PR_NUMBER={number!r} GITHUB_REPOSITORY={repository!r}")

            labels = _pr_labels(number, repository)
        except (OSError, ValueError, subprocess.CalledProcessError) as error:
            # Unsure is full: a lookup that fails must not narrow the run.
            print(f"::warning::could not read the pull request's labels ({error}); running all")
            force_full = True

    try:
        decoded = json.loads(os.environ.get("CODE_FILES") or "null")
    except json.JSONDecodeError:
        decoded = None

    valid = isinstance(decoded, list) and all(isinstance(item, str) for item in decoded)

    return select(
        event=event,
        force_full=force_full,
        labels=labels,
        code=code,
        paths=decoded if valid else None,
        repo=repo,
    )


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    repo = Path(__file__).resolve().parents[2]

    if args:
        selection = select(
            event="pull_request",
            force_full=False,
            labels=frozenset(),
            code=True,
            paths=args,
            repo=repo,
        )
    else:
        selection = _from_environment(repo)

    print(f"scope={selection.scope}: {selection.reason}")
    print(f"shards: {', '.join(selection.shards) or 'none'}")
    print(f"packages gated: {', '.join(selection.packages) or 'none'}")

    if output := os.environ.get("GITHUB_OUTPUT"):
        with open(output, "a", encoding="utf-8") as fh:
            fh.write(f"shards={json.dumps(selection.include())}\n")
            fh.write(f"scope={selection.scope}\n")
            fh.write(f"packages={','.join(selection.packages)}\n")

    if summary := os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(summary, "a", encoding="utf-8") as fh:
            fh.write(_summary(selection))

    return 0


if __name__ == "__main__":
    sys.exit(main())
