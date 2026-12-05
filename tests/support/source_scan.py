"""Shared walker for the AST guards that scan ``src/``.

The determinism guard and the crypto census guard both walk every module under ``src/``
and resolve what each file's import statements bind. One copy lives here so the two
guards cannot drift apart.
"""

from __future__ import annotations

import ast
from pathlib import Path

# ----------------------- #

ROOT = Path(__file__).resolve().parents[2]
SRC = ROOT / "src"

# ....................... #


def iter_source_files(root: Path = SRC) -> list[Path]:
    """Every ``*.py`` file under ``root``, sorted, skipping ``__pycache__``."""

    return sorted(p for p in root.rglob("*.py") if "__pycache__" not in p.parts)


def rel(path: Path, root: Path = SRC) -> str:
    """``path`` relative to ``root`` in POSIX form; the bare name for a file outside it."""

    try:
        return path.relative_to(root).as_posix()
    except ValueError:
        return path.name  # a file outside the root (e.g. a guard self-test fixture)


def import_bindings(
    tree: ast.AST,
) -> tuple[dict[str, str], dict[str, tuple[str, str]]]:
    """The names a module's import statements bind, anywhere in the file.

    :returns: ``(modules, names)``. ``modules`` maps a name bound by ``import x [as y]``
        to the module it names: ``import a.b`` binds ``a`` to ``a``, and ``import a.b as c``
        binds ``c`` to ``a.b``. ``names`` maps a name bound by ``from m import n [as l]`` to
        ``(m, n)``; a relative ``m`` keeps its leading dots (``from . import n`` gives
        ``(".", n)``).
    """

    modules: dict[str, str] = {}
    names: dict[str, tuple[str, str]] = {}

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.asname:
                    modules[alias.asname] = alias.name
                else:
                    root = alias.name.split(".", 1)[0]
                    modules[root] = root

        elif isinstance(node, ast.ImportFrom):
            module = "." * node.level + (node.module or "")
            for alias in node.names:
                names[alias.asname or alias.name] = (module, alias.name)

    return modules, names
