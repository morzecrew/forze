"""Every command that loads an application target reports a failed load by the error's type.

A validation error raised while an application reads its settings carries the input value, and
a syntax error shows its source line, so neither the message nor a traceback may be printed.
"""

from __future__ import annotations

import uuid
from pathlib import Path

import pytest

pytest.importorskip("typer")

from typer.testing import CliRunner

from forze_cli.app import app

pytestmark = pytest.mark.unit

runner = CliRunner()

_PLANTED = "postgres://app:planted-db-password@db/prod"

_SPECS_DEPS = "tests.support.schema_snapshots:deps"

_FAILING_SOURCES = {
    # An application reading its settings at import; the environment held a DSN.
    "validation-at-import": (
        (
            "from pydantic import BaseModel\n"
            "class Settings(BaseModel):\n"
            "    pool_size: int\n"
            f"Settings(pool_size={_PLANTED!r})\n"
        ),
        "ValidationError",
    ),
    # A syntax error shows its source line, here the one holding the DSN.
    "syntax": (f"DSN = {_PLANTED!r} registry = 1\n", "SyntaxError"),
    "error-at-import": (f"raise KeyError({_PLANTED!r})\n", "KeyError"),
    "factory": (f"def registry():\n    raise RuntimeError({_PLANTED!r})\n", "RuntimeError"),
    # An application that cannot configure itself may exit with a message, which Python prints.
    "exit-at-import": (f"import sys\nsys.exit({_PLANTED!r})\n", "SystemExit"),
    "exit-in-factory": (
        f"import sys\ndef registry():\n    sys.exit({_PLANTED!r})\n",
        "SystemExit",
    ),
    # A name the application's own code looks up is its data, not the reference the user gave.
    "attribute-looked-up": (
        f"class Settings:\n    pass\ngetattr(Settings(), {_PLANTED!r})\n",
        "AttributeError",
    ),
    "module-looked-up": (
        "import importlib\nimportlib.import_module('planted-db-password')\n",
        "ModuleNotFoundError",
    ),
}

# The command line with ``{ref}`` for the target, and the exit code of a failed load.
_COMMANDS = {
    "schema-deps": (["schema", "sql", "--deps", "{ref}"], 78),
    "schema-specs": (["schema", "sql", "--deps", _SPECS_DEPS, "--specs", "{ref}"], 78),
    "crypto-deps": (["crypto", "inventory", "--deps", "{ref}", "--json"], 78),
    "ops-app": (["ops", "list", "--app", "{ref}"], 78),
    # forze load exits 2 for every plan it cannot load, and forze mock 1 for every target it
    # refuses; each keeps its code.
    "load-plan": (["load", "run", "{ref}"], 2),
    "mock-app": (["mock", "serve", "{ref}"], 1),
    "dst-target": (["dst", "run", "{ref}"], 78),
    "dst-corpus": (["dst", "campaign", "{ref}"], 78),
}


def _module(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, source: str) -> str:
    """A module of *source*, importable under a name no other case shares."""

    name = f"leaky_app_{uuid.uuid4().hex}"
    (tmp_path / f"{name}.py").write_text(source)
    monkeypatch.syspath_prepend(str(tmp_path))

    return name


# ....................... #


@pytest.mark.parametrize("command", list(_COMMANDS.values()), ids=list(_COMMANDS))
@pytest.mark.parametrize("source", list(_FAILING_SOURCES.values()), ids=list(_FAILING_SOURCES))
def test_a_target_that_fails_to_load_prints_its_error_type_not_its_message(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    command: tuple[list[str], int],
    source: tuple[str, str],
) -> None:
    (args, code), (text, error_type) = command, source

    if args[:2] == ["dst", "campaign"] and "def registry" in text:
        pytest.skip("a misuse corpus is a sequence, never called")

    ref = f"{_module(tmp_path, monkeypatch, text)}:registry"
    result = runner.invoke(
        app,
        [ref if arg == "{ref}" else arg for arg in args],
        env={"FORZE_OPS_APP": None, "FORZE_MOCK_SERVER": "1"},
    )

    assert result.exit_code == code, result.output
    assert result.exception is None or isinstance(result.exception, SystemExit)
    assert error_type in result.output
    assert "planted-db-password" not in result.output
    assert "Traceback" not in result.output


@pytest.mark.parametrize("source", list(_FAILING_SOURCES.values()), ids=list(_FAILING_SOURCES))
def test_a_replayed_target_that_fails_to_load_is_named_by_its_error_type(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, source: tuple[str, str]
) -> None:
    from forze_dst.artifacts import RegressionEntry, append_regression

    text, error_type = source
    corpus = tmp_path / "regressions.jsonl"
    target = f"{_module(tmp_path, monkeypatch, text)}:registry"
    append_regression(corpus, RegressionEntry(seed=0, target=target))

    result = runner.invoke(app, ["dst", "replay", "--regression-file", str(corpus)])

    assert result.exit_code == 1, result.output
    assert f"could not be loaded ({error_type})" in result.output
    assert "planted-db-password" not in result.output


@pytest.mark.parametrize(
    ("raised", "error_type"),
    [(f"RuntimeError({_PLANTED!r})", "RuntimeError"), (f"SystemExit({_PLANTED!r})", "SystemExit")],
    ids=["error", "exit"],
)
def test_a_composition_that_fails_to_freeze_is_named_by_its_error_type(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, raised: str, error_type: str
) -> None:
    # Freezing asks every registered provider for its evidence: the application's own code.
    text = (
        "from forze.application.contracts.crypto import CryptoEvidenceSource\n"
        "from forze.application.contracts.deps import DepKey, Deps\n"
        "from forze.application.execution import DepsRegistry\n"
        "class Reporter(CryptoEvidenceSource):\n"
        "    def crypto_evidence(self):\n"
        f"        raise {raised}\n"
        "registry = DepsRegistry.from_deps(Deps.plain({DepKey('app.reporter'): Reporter()}))\n"
    )
    ref = f"{_module(tmp_path, monkeypatch, text)}:registry"

    result = runner.invoke(app, ["crypto", "inventory", "--deps", ref, "--json"])

    assert result.exit_code == 78, result.output
    assert result.exception is None or isinstance(result.exception, SystemExit)
    assert f"Cannot freeze --deps {ref!r}: {error_type}" in result.output
    assert "planted-db-password" not in result.output


def test_a_misuse_corpus_that_fails_to_iterate_is_named_by_its_error_type(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    text = f"class Corpus:\n    def __iter__(self):\n        raise RuntimeError({_PLANTED!r})\n"
    ref = f"{_module(tmp_path, monkeypatch, text + 'registry = Corpus()\n')}:registry"

    result = runner.invoke(app, ["dst", "campaign", ref])

    assert result.exit_code == 78, result.output
    assert f"Cannot load {ref!r}: RuntimeError" in result.output
    assert "planted-db-password" not in result.output


@pytest.mark.parametrize(
    ("args", "code"),
    [(["schema", "sql", "--deps", "{ref}"], 78), (["mock", "serve", "{ref}"], 1)],
    ids=["schema-deps", "mock-app"],
)
def test_a_factory_whose_signature_fails_to_read_is_not_echoed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, args: list[str], code: int
) -> None:
    # Reading a factory's signature runs its ``__signature__``, which is the application's code.
    text = (
        "class Factory:\n"
        "    @property\n"
        "    def __signature__(self):\n"
        f"        raise SystemExit({_PLANTED!r})\n"
        "    def __call__(self):\n"
        f"        raise RuntimeError({_PLANTED!r})\n"
        "registry = Factory()\n"
    )
    ref = f"{_module(tmp_path, monkeypatch, text)}:registry"

    result = runner.invoke(
        app, [ref if arg == "{ref}" else arg for arg in args], env={"FORZE_MOCK_SERVER": "1"}
    )

    assert result.exit_code == code, result.output
    assert result.exception is None or isinstance(result.exception, SystemExit)
    assert "planted-db-password" not in result.output


@pytest.mark.parametrize(
    ("ref", "named"),
    [
        (
            "no_such_module_anywhere:deps",
            "ModuleNotFoundError (no module named 'no_such_module_anywhere')",
        ),
        (f"{_SPECS_DEPS.partition(':')[0]}:absent", "AttributeError (no attribute 'absent')"),
    ],
    ids=["module", "attribute"],
)
def test_a_missing_module_or_attribute_is_named(ref: str, named: str) -> None:
    result = runner.invoke(app, ["schema", "sql", "--deps", ref])

    assert result.exit_code == 78
    assert named in result.stderr


@pytest.mark.parametrize(
    ("args", "message"),
    [
        (["schema", "sql", "--deps", "no-colon"], "of the form 'module:attribute'"),
        (["dst", "run", "forze_dst.derive:DEFAULT_CREATE_VERBS"], "is not a Simulation"),
    ],
    ids=["malformed-reference", "not-a-simulation"],
)
def test_the_loader_s_own_refusal_keeps_its_guidance(args: list[str], message: str) -> None:
    result = runner.invoke(app, args)

    assert result.exit_code == 78
    assert message in result.output
