"""Every file an import reads is a regular file inside the archive directory.

# covers: forze_kits.integrations.portability.import_
# covers: forze_kits.integrations.portability.format

A manifest path is relative, ``/``-separated and canonical — the form the exporter writes — and
nothing in the archive may be a link. A blob object is a regular file named by a SHA-256 digest,
and a file the manifest lists twice is refused: all checked before a single row lands. The
digest an index row records is checked as that row imports.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import os
import shutil
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from forze.application.execution import ExecutionRuntime
from forze.base.exceptions import CoreException, ExceptionKind
from forze_kits.integrations.portability import (
    UNTENANTED,
    FullScope,
    ImportReport,
    export_archive,
    import_archive,
)
from forze_mock.state import MockState
from tests.support.portability_corpus import (
    mock_runtime,
    order_corpus,
    read_orders,
    seed_attachments,
    seed_orders,
)
from tests.support.quiesce import attested_report

# ----------------------- #

_ORDERS = "documents/orders.jsonl.gz"
_INDEX = "blobs/attachments/index.jsonl.gz"
_OBJECTS = "blobs/attachments/objects"

needs_symlinks = pytest.mark.skipif(
    not hasattr(os, "symlink") or os.name == "nt", reason="symlinks need a POSIX filesystem"
)


async def _archive(tmp_path: Path) -> tuple[Path, list[Any]]:
    """A plaintext, untenanted archive of three orders and one blob, plus the seeded order ids."""

    source = mock_runtime(MockState(), with_blobs=True)

    async with source.scope():
        ctx = source.get_context()
        seeded = await seed_orders(ctx, order_corpus(3))
        await seed_attachments(ctx, [(b"blob bytes", {"kind": "invoice"})])

    archive = tmp_path / "archive"

    async with source.scope():
        await export_archive(
            source,
            archive,
            scope=FullScope(quiesce=attested_report(), tenants=UNTENANTED),
        )

    return archive, list(seeded)


def _edit_manifest(archive: Path, edit: Callable[[dict[str, Any]], None]) -> None:
    path = archive / "manifest.json"
    manifest = json.loads(path.read_text())
    edit(manifest)
    path.write_text(json.dumps(manifest))


def _entry(manifest: dict[str, Any], path: str) -> dict[str, Any]:
    return next(one for one in manifest["files"] if one["path"] == path)


async def _import(archive: Path) -> tuple[ExecutionRuntime, ImportReport]:
    target = mock_runtime(MockState(), with_blobs=True)

    async with target.scope():
        report = await import_archive(target, archive)

    return target, report


async def _assert_refused_before_any_row(archive: Path, ids: list[Any], match: str) -> None:
    target = mock_runtime(MockState(), with_blobs=True)

    async with target.scope():
        with pytest.raises(CoreException, match=match) as excinfo:
            await import_archive(target, archive)

        assert excinfo.value.kind is ExceptionKind.PRECONDITION

        with pytest.raises(CoreException, match="Documents not found"):
            await read_orders(target.get_context(), ids)


# ....................... #


async def test_an_archive_from_the_exporter_imports(tmp_path: Path) -> None:
    archive, ids = await _archive(tmp_path)

    target, report = await _import(archive)

    assert report.total_imported == len(ids)
    assert report.total_blobs == 1

    async with target.scope():
        assert set(await read_orders(target.get_context(), ids)) == set(ids)


# ....................... #
# Manifest paths are plain relative paths inside the archive


@pytest.mark.parametrize(
    "spelling",
    [
        pytest.param(lambda outside: str(outside), id="absolute"),
        pytest.param(lambda outside: f"documents/../../{outside.parent.name}/{outside.name}", id="dotdot"),
        pytest.param(lambda _outside: "documents/./orders.jsonl.gz", id="dot-segment"),
        pytest.param(lambda _outside: "documents//orders.jsonl.gz", id="empty-segment"),
        pytest.param(lambda _outside: "documents/orders\x00.jsonl.gz", id="nul-byte"),
    ],
)
async def test_a_manifest_path_must_be_a_plain_path_inside_the_archive(
    tmp_path: Path, spelling: Callable[[Path], str]
) -> None:
    archive, ids = await _archive(tmp_path)

    # A copy of a real data file outside the archive, so its checksum matches the entry.
    outside = tmp_path / "elsewhere" / "orders.jsonl.gz"
    outside.parent.mkdir()
    shutil.copy(archive / _ORDERS, outside)

    def add_entry(manifest: dict[str, Any]) -> None:
        manifest["files"].append({**_entry(manifest, _ORDERS), "path": spelling(outside)})

    _edit_manifest(archive, add_entry)

    await _assert_refused_before_any_row(archive, ids, "plain relative path inside the archive")


async def test_a_file_listed_twice_is_refused(tmp_path: Path) -> None:
    archive, ids = await _archive(tmp_path)

    def duplicate(manifest: dict[str, Any]) -> None:
        manifest["files"].append(dict(_entry(manifest, _ORDERS)))

    _edit_manifest(archive, duplicate)

    await _assert_refused_before_any_row(archive, ids, "more than once")


# ....................... #
# No component below the archive root is a link, and each file is a regular one


@needs_symlinks
async def test_a_data_file_that_is_a_symlink_is_refused(tmp_path: Path) -> None:
    archive, ids = await _archive(tmp_path)

    outside = tmp_path / "orders.jsonl.gz"
    (archive / _ORDERS).rename(outside)
    (archive / _ORDERS).symlink_to(outside)

    await _assert_refused_before_any_row(archive, ids, "link")


@needs_symlinks
async def test_a_manifest_that_is_a_symlink_is_refused(tmp_path: Path) -> None:
    archive, ids = await _archive(tmp_path)

    outside = tmp_path / "manifest.json"
    (archive / "manifest.json").rename(outside)
    (archive / "manifest.json").symlink_to(outside)

    await _assert_refused_before_any_row(archive, ids, "link")


@needs_symlinks
async def test_a_data_directory_that_is_a_symlink_is_refused(tmp_path: Path) -> None:
    archive, ids = await _archive(tmp_path)

    outside = tmp_path / "documents-elsewhere"
    (archive / "documents").rename(outside)
    (archive / "documents").symlink_to(outside, target_is_directory=True)

    await _assert_refused_before_any_row(archive, ids, "link")


@needs_symlinks
async def test_a_blob_object_that_is_a_symlink_is_refused(tmp_path: Path) -> None:
    archive, ids = await _archive(tmp_path)

    (stored,) = (archive / _OBJECTS).iterdir()
    outside = tmp_path / stored.name
    stored.rename(outside)
    stored.symlink_to(outside)

    await _assert_refused_before_any_row(archive, ids, "link")


@needs_symlinks
async def test_a_blob_objects_directory_that_is_a_symlink_is_refused(tmp_path: Path) -> None:
    archive, ids = await _archive(tmp_path)

    outside = tmp_path / "objects-elsewhere"
    (archive / _OBJECTS).rename(outside)
    (archive / _OBJECTS).symlink_to(outside, target_is_directory=True)

    await _assert_refused_before_any_row(archive, ids, "link")


@needs_symlinks
async def test_an_unlisted_symlink_anywhere_in_the_archive_is_refused(tmp_path: Path) -> None:
    archive, ids = await _archive(tmp_path)

    (archive / "specs" / "elsewhere").symlink_to(tmp_path)

    await _assert_refused_before_any_row(archive, ids, "link")


async def test_a_blob_object_that_is_not_a_regular_file_is_refused(tmp_path: Path) -> None:
    archive, ids = await _archive(tmp_path)

    (stored,) = (archive / _OBJECTS).iterdir()
    stored.unlink()
    stored.mkdir()

    await _assert_refused_before_any_row(archive, ids, "not a regular file")


async def test_a_data_path_that_is_not_a_regular_file_is_refused(tmp_path: Path) -> None:
    archive, ids = await _archive(tmp_path)

    (archive / _ORDERS).unlink()
    (archive / _ORDERS).mkdir()

    await _assert_refused_before_any_row(archive, ids, "not a regular file")


# ....................... #
# A blob object is named by a SHA-256


async def test_a_blob_index_row_must_name_its_object_by_sha256(tmp_path: Path) -> None:
    archive, _ids = await _archive(tmp_path)

    index = archive / _INDEX
    rows = [json.loads(line) for line in gzip.decompress(index.read_bytes()).splitlines()]
    rows[0]["sha256"] = "../../../elsewhere"
    index.write_bytes(gzip.compress(b"".join(json.dumps(row).encode() + b"\n" for row in rows)))

    def rehash(manifest: dict[str, Any]) -> None:
        _entry(manifest, _INDEX)["sha256"] = hashlib.sha256(index.read_bytes()).hexdigest()

    _edit_manifest(archive, rehash)

    target = mock_runtime(MockState(), with_blobs=True)

    async with target.scope():
        with pytest.raises(CoreException, match="not a SHA-256") as excinfo:
            await import_archive(target, archive)

    assert excinfo.value.kind is ExceptionKind.PRECONDITION


async def test_a_blob_object_must_be_named_by_a_sha256(tmp_path: Path) -> None:
    archive, ids = await _archive(tmp_path)

    (archive / _OBJECTS / "notes.txt").write_bytes(b"not an object")

    await _assert_refused_before_any_row(archive, ids, "not named by a SHA-256")


async def test_a_listed_data_file_that_is_missing_is_refused(tmp_path: Path) -> None:
    archive, ids = await _archive(tmp_path)

    (archive / _ORDERS).unlink()

    await _assert_refused_before_any_row(archive, ids, "missing")
