"""Tests for the CI shard selection (.github/scripts/ci_select_shards.py).

A pull request runs only the test shards its change can reach. A mistake in that choice
fails open: a shard that should have run is skipped, and a skipped shard looks exactly
like a passing one. So these tests pin each rule from both sides — what it selects, and
that the full matrix still runs whenever the script cannot be sure:

- a core, support, conftest, packaging, workflow or unknown path runs everything;
- a push, the ``ci-full`` label (read at run time) and ``force_full`` run everything;
- a package change selects exactly the shards whose import closure contains it, and that
  closure follows imports transitively, through ``tests.support``, through function-level
  imports, through dotted string references and through other shards' fixtures;
- a test-only change selects its own shard and the shards that import the changed file.

The rules are checked on a small synthetic tree, where the expected answer is known, and
then against this repository.
"""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path
from types import ModuleType

import pytest

# ----------------------- #

_REPO = Path(__file__).resolve().parents[2]
_SCRIPTS = _REPO / ".github" / "scripts"


def _load_script(name: str) -> ModuleType:
    spec = importlib.util.spec_from_file_location(name, _SCRIPTS / f"{name}.py")

    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load script {name}")

    module = importlib.util.module_from_spec(spec)
    # dataclass processing resolves the defining module via sys.modules.
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)

    return module


selector = _load_script("ci_select_shards")


def _select(
    paths: list[str] | None,
    *,
    repo: Path = _REPO,
    event: str = "pull_request",
    labels: frozenset[str] = frozenset(),
    force_full: bool = False,
    code: bool = True,
):
    return selector.select(
        event=event,
        force_full=force_full,
        labels=labels,
        code=code,
        paths=paths,
        repo=repo,
    )


# ----------------------- #
# Synthetic tree: the answer is known in advance


_TREE = {
    "src/forze/__init__.py": "",
    "src/forze_a/__init__.py": "import forze_b\n",
    "src/forze_b/__init__.py": "import forze\n",
    "src/forze_c/__init__.py": "",
    "src/forze_d/__init__.py": "",
    "src/forze_e/__init__.py": "",
    "src/forze_f/__init__.py": "",
    "tests/__init__.py": "",
    "tests/conftest.py": "",
    "tests/support/__init__.py": "",
    "tests/support/helper.py": "import forze, forze_c\n",
    "tests/unit/test_everything.py": "import forze_a, forze_c, forze_d, forze_e, forze_f\n",
    "tests/unit/_shared.py": "",
    "tests/integration/conftest.py": "",
    "tests/integration/_models.py": "",
    # forze_a directly; forze_b only through forze_a's own imports.
    "tests/integration/test_alpha/test_a.py": "import forze_a\n",
    "tests/integration/test_alpha/_fixtures.py": "",
    "tests/integration/test_alpha/data.sql": "select 1;\n",
    # forze_c only through tests.support.
    "tests/integration/test_beta/test_b.py": "from tests.support.helper import x\n",
    # forze_d only inside a function; another shard's fixture; a unit helper; a shared model.
    "tests/integration/test_gamma/test_g.py": (
        "from tests.integration.test_alpha._fixtures import f\n"
        "from tests.unit._shared import s\n"
        "from tests.integration._models import m\n"
        "def test_g():\n"
        "    import forze_d\n"
    ),
    # forze_e only as a mock.patch target string; a bare name does not count.
    "tests/integration/test_delta/test_d.py": (
        'TARGET = "forze_e.module.attribute"\nNAME = "forze_f"\n'
    ),
    "tests/integration/test_examples/test_e.py": "",
    "examples/demo.py": "import forze_d\n",
}

_SHARDS = {
    "unit": "tests/unit",
    "alpha": "tests/integration/test_alpha",
    "beta": "tests/integration/test_beta",
    "gamma": "tests/integration/test_gamma",
    "delta": "tests/integration/test_delta",
    "examples": "tests/integration/test_examples",
}


@pytest.fixture
def tree(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    for relative, content in _TREE.items():
        path = tmp_path / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")

    monkeypatch.setattr(selector, "SHARDS", _SHARDS)

    return tmp_path


def _shards(tree: Path, *paths: str) -> set[str]:
    selection = _select(list(paths), repo=tree)

    assert selection.scope == "partial", selection.reason

    return set(selection.shards)


def test_a_package_selects_the_shards_that_import_it(tree: Path) -> None:
    assert _shards(tree, "src/forze_a/x.py") == {"unit", "alpha"}


def test_the_closure_is_transitive_over_the_package_graph(tree: Path) -> None:
    """``alpha`` never names ``forze_b``; it imports ``forze_a``, which does."""

    assert _shards(tree, "src/forze_b/x.py") == {"unit", "alpha"}


def test_the_closure_follows_tests_support(tree: Path) -> None:
    """``beta`` reaches ``forze_c`` only through ``tests.support.helper``."""

    assert _shards(tree, "src/forze_c/x.py") == {"unit", "beta"}


def test_function_level_imports_and_the_examples_tree_count(tree: Path) -> None:
    """``gamma`` imports ``forze_d`` inside a test; the examples shard runs ``examples/``."""

    assert _shards(tree, "src/forze_d/x.py") == {"unit", "gamma", "examples"}


def test_a_dotted_string_reference_counts_and_a_bare_name_does_not(tree: Path) -> None:
    """A patch target imports its module; ``"forze_f"`` may be a logger or extra name."""

    assert _shards(tree, "src/forze_e/x.py") == {"unit", "delta"}
    assert _shards(tree, "src/forze_f/x.py") == {"unit"}


def test_a_shards_own_file_selects_it(tree: Path) -> None:
    assert _shards(tree, "tests/integration/test_beta/test_b.py") == {"unit", "beta"}
    assert _shards(tree, "tests/integration/test_alpha/data.sql") == {"unit", "alpha"}


def test_a_fixture_another_shard_imports_selects_both(tree: Path) -> None:
    assert _shards(tree, "tests/integration/test_alpha/_fixtures.py") == {
        "unit",
        "alpha",
        "gamma",
    }


def test_a_unit_helper_an_integration_shard_imports_selects_it(tree: Path) -> None:
    assert _shards(tree, "tests/unit/_shared.py") == {"unit", "gamma"}
    assert _shards(tree, "tests/unit/test_everything.py") == {"unit"}


def test_a_shared_test_module_selects_its_importers(tree: Path) -> None:
    assert _shards(tree, "tests/integration/_models.py") == {"unit", "gamma"}


def test_examples_select_the_examples_shard_and_unit(tree: Path) -> None:
    assert _shards(tree, "examples/demo.py") == {"unit", "examples"}


@pytest.mark.parametrize(
    "path",
    [
        "src/forze/x.py",
        "tests/support/helper.py",
        "tests/conftest.py",
        "tests/__init__.py",
        "tests/integration/conftest.py",
        "pyproject.toml",
        "uv.lock",
        ".python-version",
        ".github/workflows/ci.yml",
        ".github/scripts/ci_select_shards.py",
        "src/forze_unknown/x.py",
        "src/py.typed",
        "tests/README.md",
        ".gitleaks.toml",
    ],
)
def test_a_path_no_rule_can_place_runs_everything(tree: Path, path: str) -> None:
    selection = _select([path, "src/forze_a/x.py"], repo=tree)

    assert selection.scope == "full", path
    assert set(selection.shards) == set(_SHARDS)
    assert path in selection.reason


def test_a_file_that_does_not_parse_runs_everything(tree: Path) -> None:
    (tree / "tests/integration/test_beta/test_broken.py").write_text("def (:\n", encoding="utf-8")

    selection = _select(["src/forze_a/x.py"], repo=tree)

    assert selection.scope == "full"
    assert "test_broken.py" in selection.reason


def test_coverage_gates_only_packages_whose_every_importer_ran(tree: Path) -> None:
    """``forze_a`` and ``forze_b`` are imported only by unit and alpha, so a partial run of
    those two measures them completely; ``forze_c`` and core are also imported by beta,
    which did not run.
    """

    selection = _select(["src/forze_a/x.py"], repo=tree)

    assert {"forze_a", "forze_b"} <= set(selection.packages)
    assert "forze_c" not in selection.packages
    assert "forze" not in selection.packages


# ----------------------- #
# Events, labels and force_full


@pytest.mark.parametrize("event", ["push", "workflow_dispatch", "workflow_call", "schedule"])
def test_anything_but_a_pull_request_runs_everything(event: str) -> None:
    selection = _select(["tests/unit/test_x.py"], event=event)

    assert selection.scope == "full"
    assert selection.shards == tuple(selector.SHARDS)


def test_the_ci_full_label_runs_everything() -> None:
    selection = _select(["tests/unit/test_x.py"], labels=frozenset({"ci-full", "docs"}))

    assert selection.scope == "full"
    assert "ci-full" in selection.reason


def test_force_full_runs_everything() -> None:
    selection = _select(["tests/unit/test_x.py"], force_full=True)

    assert selection.scope == "full"


def test_a_missing_changed_file_list_runs_everything() -> None:
    assert _select(None).scope == "full"
    assert _select([]).scope == "full"


def test_no_code_change_selects_no_shard() -> None:
    """A docs-only change never reaches the selection's paths: ``code`` is false."""

    selection = _select([], code=False)

    assert selection.scope == "none"
    assert selection.shards == ()
    assert selection.include() == []


def _environment(monkeypatch: pytest.MonkeyPatch, **values: str) -> None:
    for name in ("FORCE_FULL", "CODE", "CODE_FILES", "PR_NUMBER", "GITHUB_REPOSITORY"):
        monkeypatch.delenv(name, raising=False)

    monkeypatch.setenv("GITHUB_EVENT_NAME", "pull_request")
    monkeypatch.setenv("CODE", "true")
    monkeypatch.setenv("PR_NUMBER", "7")
    monkeypatch.setenv("GITHUB_REPOSITORY", "owner/repo")
    monkeypatch.setenv("CODE_FILES", json.dumps(["tests/unit/test_x.py"]))

    for name, value in values.items():
        monkeypatch.setenv(name, value)


def test_the_label_is_read_at_run_time_not_from_the_event(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The lookup happens when the job runs, so a re-run after labelling picks it up."""

    _environment(monkeypatch)
    asked: list[tuple[str, str]] = []

    def labels(number: str, repository: str) -> frozenset[str]:
        asked.append((number, repository))
        return frozenset({"ci-full"})

    monkeypatch.setattr(selector, "_pr_labels", labels)

    assert selector._from_environment(_REPO).scope == "full"
    assert asked == [("7", "owner/repo")]

    monkeypatch.setattr(selector, "_pr_labels", lambda number, repository: frozenset())

    assert selector._from_environment(_REPO).scope == "partial"


def test_a_label_lookup_that_fails_runs_everything(monkeypatch: pytest.MonkeyPatch) -> None:
    _environment(monkeypatch)

    def broken(number: str, repository: str) -> frozenset[str]:
        raise OSError("gh: not found")

    monkeypatch.setattr(selector, "_pr_labels", broken)

    assert selector._from_environment(_REPO).scope == "full"


def test_an_unreadable_changed_file_list_runs_everything(monkeypatch: pytest.MonkeyPatch) -> None:
    """Above the size the workflow passes, ``CODE_FILES`` arrives empty."""

    monkeypatch.setattr(selector, "_pr_labels", lambda number, repository: frozenset())

    for value in ("", "not json", '{"a": 1}'):
        _environment(monkeypatch, CODE_FILES=value)

        assert selector._from_environment(_REPO).scope == "full", value


def test_main_writes_the_matrix_scope_and_packages(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    output = tmp_path / "output"
    summary = tmp_path / "summary"
    monkeypatch.setenv("GITHUB_OUTPUT", str(output))
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(summary))

    assert selector.main(["tests/unit/test_x.py"]) == 0

    written = dict(line.split("=", 1) for line in output.read_text().splitlines())

    assert json.loads(written["shards"]) == [{"name": "unit", "path": "tests/unit"}]
    assert written["scope"] == "partial"
    assert "Scope:** partial" in summary.read_text()


# ----------------------- #
# This repository


def test_a_core_change_runs_everything() -> None:
    selection = _select(["src/forze/application/__init__.py"])

    assert selection.scope == "full"
    assert selection.shards == tuple(selector.SHARDS)


def test_a_fastapi_change_selects_unit_and_the_shards_that_import_it() -> None:
    selection = _select(["src/forze_fastapi/__init__.py"])
    importers = {
        name
        for name, closure in selector.closures(_REPO).items()
        if "forze_fastapi" in closure.packages
    }

    assert selection.scope == "partial"
    assert set(selection.shards) == {"unit"} | importers
    # Pinned so the derivation cannot drift to "everything" or "nothing" unnoticed.
    assert {"fastapi", "gcs", "load", "postgres", "redis", "s3", "examples"} <= importers
    assert not {"kafka", "vault", "neo4j", "temporal"} & importers


def test_a_unit_only_change_selects_only_unit() -> None:
    assert _select(["tests/unit/test_forze/test_nothing_imports_this.py"]).shards == ("unit",)


def test_an_unknown_src_path_runs_everything() -> None:
    assert _select(["src/forze_not_a_package/x.py"]).scope == "full"


def test_examples_select_the_examples_shard_unit_and_any_importer() -> None:
    selection = _select(["examples/quickstart/app.py"])

    assert selection.scope == "partial"
    assert {"unit", "examples"} <= set(selection.shards)


@pytest.mark.parametrize("name", sorted(selector.SHARDS))
def test_every_shard_is_reachable_by_a_partial_run(name: str) -> None:
    directory = _REPO / selector.SHARDS[name]
    sample = next(iter(sorted(directory.rglob("test_*.py"))))
    selection = _select([sample.relative_to(_REPO).as_posix()])

    assert selection.scope == "partial", selection.reason
    assert name in selection.shards


def test_the_quality_inputs_select_only_unit() -> None:
    selection = _select(
        [
            "CONTRIBUTING.md",
            ".agents/skills/gitmoji-conventional/SKILL.md",
            "skills/forze-wiring/SKILL.md",
        ]
    )

    assert selection.shards == ("unit",)


def test_every_manifested_leg_is_found_by_the_static_scan_under_a_ci_shard() -> None:
    """A partial run's conformance gate sees only literal marks under the shards that ran.

    A leg declared any other way would drop out of partial runs — main still runs everything,
    but the drop would be silent — so every manifested leg must be readable from the source
    of some shard.
    """

    checker = _load_script("conformance_manifest")
    manifest = checker.load_manifest(_REPO / "pyproject.toml")
    manifested = {
        (plane.name, engine) for plane in manifest.planes.values() for engine in plane.engines
    }
    found = checker.legs_declared_under([_REPO / path for path in selector.SHARDS.values()])

    assert manifested <= found, f"legs no shard declares literally: {sorted(manifested - found)}"
