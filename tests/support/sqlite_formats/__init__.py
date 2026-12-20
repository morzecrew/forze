"""SQLite store files as each format wrote them, and what the framework's specs store in them.

A sealed row holds a spec's stored mapping, so a release that changes a framework model
changes what every existing store holds. Each format keeps three files here, written once by
the release that introduced it and never rewritten:

- ``format-<n>.state.sql`` and ``format-<n>.state.counters.sql``: the two files of a store
  holding one row of every framework document spec and one counter, sealed under
  :data:`~tests.support.sqlite_store.MASTER`, as SQL text (the repository refuses binaries);
- ``format-<n>.fields.json``: each framework spec's stored fields and their types.

A model change then fails the tests unless the format moves with a migration, or the change
decodes from an old row as it is and is listed in :data:`DECODES_AS_IS`. A release that adds
a format writes its files::

    uv run python -c "import asyncio; from tests.support.sqlite_formats import write_format; \\
        asyncio.run(write_format())"
"""

from __future__ import annotations

import enum
import json
import re
import sqlite3
import types
import typing
import zlib
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Final
from uuid import UUID

from pydantic import BaseModel

from forze.application.contracts.counter import CounterSpec
from forze.application.contracts.document import DocumentSpec
from forze_sqlite.kernel.sealed import FORMAT
from tests.support.framework_documents import framework_document_specs
from tests.support.sqlite_store import sqlite_store

# ----------------------- #

HERE: Final = Path(__file__).parent

STEMS: Final = ("state", "state.counters")
"""The two files of a store named ``state``."""

COUNTER: Final = CounterSpec(name="authn_lockout")
COUNTER_SUFFIX: Final = "authn_lockout:fixture:0"
COUNTER_VALUE: Final = 3

AT: Final = datetime(2026, 1, 1, tzinfo=UTC)

DECODES_AS_IS: Final[dict[str, frozenset[str]]] = {}
"""Per spec, fields added since its format that an old row decodes without: each has a
default, so a row that lacks it validates."""

ADDED_AFTER: Final[dict[str, int]] = {"security_floor": 1}
"""Per framework spec added since a format, the last format written without it. A store that
format wrote holds no row of it, which reads as absent, so the format pins nothing for it."""


def in_format(version: int, specs: list[DocumentSpec[Any, Any, Any, Any]]) -> list[Any]:
    """The *specs* format *version* holds a row of."""

    return [spec for spec in specs if ADDED_AFTER.get(str(spec.name), 0) < version]

# ....................... #


def _type_name(annotation: Any) -> str:
    text = annotation.__name__ if isinstance(annotation, type) else str(annotation)

    return re.sub(r"\b[\w.]+\.(\w+)", r"\1", text.replace("typing.", ""))


def _models_in(annotation: Any) -> list[type[BaseModel]]:
    if isinstance(annotation, type) and issubclass(annotation, BaseModel):
        return [annotation]

    return [model for arg in typing.get_args(annotation) for model in _models_in(arg)]


def _fields(model: type[BaseModel], prefix: str = "") -> dict[str, str]:
    out: dict[str, str] = {}

    for name, field in model.model_fields.items():
        out[prefix + name] = _type_name(field.annotation)

        for nested in _models_in(field.annotation):
            out.update(_fields(nested, f"{prefix}{name}."))

    return out


def stored_fields(spec: DocumentSpec[Any, Any, Any, Any]) -> dict[str, str]:
    """*spec*'s stored fields and their types; a nested model's fields as ``outer.inner``."""

    fields = _fields(spec.write["domain"])  # type: ignore[index]

    return {name: kind for name, kind in fields.items() if name not in spec.write_omit_fields}


def pinned_fields(version: int) -> dict[str, dict[str, str]]:
    """The stored fields format *version* pinned, per spec name."""

    return json.loads((HERE / f"format-{version}.fields.json").read_text())


# ....................... #


def _sample(annotation: Any, seed: int) -> Any:
    origin, args = typing.get_origin(annotation), typing.get_args(annotation)

    if origin is typing.Literal:
        return args[0]

    if origin in (typing.Union, types.UnionType):
        return _sample(next(arg for arg in args if arg is not type(None)), seed)

    if origin in (list, tuple, set, frozenset, dict):
        return origin()

    if isinstance(annotation, type) and issubclass(annotation, enum.Enum):
        return next(iter(annotation))

    samples: dict[Any, Any] = {
        str: f"fixture-{seed}",
        int: seed,
        bool: True,
        UUID: UUID(int=seed),
        datetime: AT,
    }

    return samples[annotation]


def sample_payload(spec: DocumentSpec[Any, Any, Any, Any]) -> dict[str, Any]:
    """The fixture row's create payload: each required field of *spec*'s create command, its
    value seeded by the field's name, so a field added later leaves the others' values be."""

    command = spec.write["create_cmd"]  # type: ignore[index]

    return {
        name: _sample(field.annotation, zlib.crc32(name.encode()) % 1000 + 1)
        for name, field in command.model_fields.items()
        if field.is_required()
    }


def sample_id(spec: DocumentSpec[Any, Any, Any, Any]) -> UUID:
    """The fixed id of *spec*'s fixture row; a spec added since a format numbers after those
    it holds, so their ids stay put."""

    names = sorted(
        (str(each.name) for each in framework_document_specs()),
        key=lambda name: ADDED_AFTER.get(name, 0),
    )

    return UUID(int=1000 + names.index(str(spec.name)))


# ....................... #


async def write_format() -> None:
    """Write this build's format files: the store's two files as SQL, and the fields."""

    specs = framework_document_specs()
    work = HERE / f"format-{FORMAT}.work"
    work.mkdir(mode=0o700)
    store = sqlite_store(
        work, documents=[str(spec.name) for spec in specs], counters=[str(COUNTER.name)]
    )

    for spec in specs:
        payload = spec.write["create_cmd"](**sample_payload(spec))  # type: ignore[index]
        await store.ctx.document.command(spec).create(payload, id=sample_id(spec))

    await store.ctx.counter(COUNTER).reset(COUNTER_VALUE, suffix=COUNTER_SUFFIX)
    await store.close()

    for stem in STEMS:
        with sqlite3.connect(work / f"{stem}.db") as conn:
            dump = "\n".join(conn.iterdump())
            (version,) = conn.execute("PRAGMA user_version").fetchone()
        conn.close()
        (HERE / f"format-{FORMAT}.{stem}.sql").write_text(
            f"{dump}\nPRAGMA user_version={version};\n"
        )
        (work / f"{stem}.db").unlink()

    work.rmdir()
    fields = {str(spec.name): stored_fields(spec) for spec in specs}
    (HERE / f"format-{FORMAT}.fields.json").write_text(
        json.dumps(fields, indent=2, sort_keys=True) + "\n"
    )


def restore_format(version: int, directory: Path) -> None:
    """Build ``state.db`` and ``state.counters.db`` in *directory* as format *version* wrote
    them."""

    directory.chmod(0o700)

    for stem in STEMS:
        target = directory / f"{stem}.db"

        with sqlite3.connect(target) as conn:
            conn.executescript((HERE / f"format-{version}.{stem}.sql").read_text())
        conn.close()
        target.chmod(0o600)
