"""Store files a release wrote open under every later build, and a framework model change
without a migration fails here."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from forze.application.contracts.document import DocumentSpec
from forze_sqlite.kernel.sealed import FORMAT
from tests.support.framework_documents import framework_document_specs
from tests.support.sqlite_formats import (
    COUNTER,
    COUNTER_SUFFIX,
    COUNTER_VALUE,
    DECODES_AS_IS,
    in_format,
    pinned_fields,
    restore_format,
    sample_id,
    sample_payload,
    stored_fields,
)
from tests.support.sqlite_store import sqlite_store

# ----------------------- #

SPECS = framework_document_specs()
PINNED = in_format(FORMAT, SPECS)


def _name(spec: DocumentSpec[Any, Any, Any, Any]) -> str:
    return str(spec.name)


@pytest.mark.parametrize("version", range(1, FORMAT + 1))
async def test_a_store_written_by_an_earlier_format_opens_and_reads_back(
    tmp_path: Path, version: int
) -> None:
    restore_format(version, tmp_path)
    store = sqlite_store(tmp_path, documents=map(_name, SPECS), counters=[str(COUNTER.name)])

    for spec in in_format(version, SPECS):
        row = await store.ctx.document.query(spec).get(sample_id(spec))
        shown = {name: value for name, value in sample_payload(spec).items() if hasattr(row, name)}

        assert {name: getattr(row, name) for name in shown} == shown, spec.name

    assert await store.ctx.counter(COUNTER).incr(by=0, suffix=COUNTER_SUFFIX) == COUNTER_VALUE
    await store.close()


def test_every_framework_spec_is_pinned() -> None:
    assert sorted(pinned_fields(FORMAT)) == sorted(map(_name, PINNED))


@pytest.mark.parametrize("spec", PINNED, ids=_name)
def test_a_spec_stores_what_its_format_pinned(spec: DocumentSpec[Any, Any, Any, Any]) -> None:
    pinned = pinned_fields(FORMAT)[_name(spec)]
    current = stored_fields(spec)
    as_is = DECODES_AS_IS.get(_name(spec), frozenset())

    changed = sorted(name for name, kind in pinned.items() if current.get(name) != kind)
    added = sorted(set(current) - set(pinned) - as_is)

    assert not changed and not added, (
        f"{spec.name}: stored fields changed {changed} or added {added} since format {FORMAT}. "
        "Rows already stored hold the old shape: move the format with a migration, or list "
        "a field added with a default in DECODES_AS_IS."
    )


def test_a_field_said_to_decode_as_is_has_a_default() -> None:
    by_name = {_name(spec): spec for spec in SPECS}

    for spec_name, names in DECODES_AS_IS.items():
        domain = by_name[spec_name].write["domain"]  # type: ignore[index]

        for name in names:
            assert not domain.model_fields[name].is_required(), f"{spec_name}.{name}"
