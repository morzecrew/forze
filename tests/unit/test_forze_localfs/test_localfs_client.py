"""The directory store's client against real files: format, keys, conditions, refusals."""

from __future__ import annotations

import hashlib
import json
import os
import stat
from datetime import timedelta
from pathlib import Path

import pytest

from forze.application.contracts.storage import (
    OVERWRITE_PRECONDITION_FAILED_CODE,
    RANGE_NOT_SATISFIABLE_CODE,
    READ_PRECONDITION_FAILED_CODE,
)
from forze.application.integrations.storage.client import ObjectStoragePartInfo
from forze.base.exceptions import CoreException, ExceptionKind
from forze_localfs import LocalFsClient, LocalFsStorageConfig
from forze_localfs.kernel import disk

from .conftest import ports

# ----------------------- #

_AS_ROOT = os.geteuid() == 0
_ID = "0" * 32


def _files(root: Path) -> list[Path]:
    return sorted(path for path in root.rglob("*") if path.is_file())


def _records(bucket: Path) -> list[dict]:
    return [json.loads(path.read_text()) for path in bucket.glob("objects/*/*.json")]


@pytest.fixture
async def bucket(client: LocalFsClient, root: Path) -> Path:
    await client.create_bucket("files")

    return root / "files"


# ....................... #


async def test_etag_is_the_quoted_sha256_of_the_bytes(client: LocalFsClient, bucket: Path) -> None:
    await client.upload_bytes("files", "a.txt", b"hello", content_type="text/plain")

    digest = hashlib.sha256(b"hello").hexdigest()
    [record] = _records(bucket)
    head = await client.head_object("files", "a.txt")

    assert record["etag"] == f'"{digest}"'
    # The head strips the quotes like the S3 and GCS clients; HTTP adds them back.
    assert head.etag == digest
    assert head.size == 5
    assert head.content_type == "text/plain"


async def test_the_etag_survives_a_multipart_write(client: LocalFsClient, bucket: Path) -> None:
    upload = await client.create_multipart_upload("files", "big.bin")
    await client.upload_multipart_part("files", "big.bin", upload_id=upload, part_number=1, data=b"ab")
    await client.upload_multipart_part("files", "big.bin", upload_id=upload, part_number=2, data=b"cd")
    await client.complete_multipart_upload(
        "files",
        "big.bin",
        upload_id=upload,
        parts=[ObjectStoragePartInfo(part_number=2), ObjectStoragePartInfo(part_number=1)],
    )

    head = await client.head_object("files", "big.bin")

    assert head.etag == hashlib.sha256(b"abcd").hexdigest()
    assert (await client.download_bytes("files", "big.bin")).data == b"abcd"


# ....................... #


@pytest.mark.parametrize(
    ("first", "second"),
    [("a/./b", "a/b"), ("Report", "report"), ("a", "a/b"), ("a/b/", "a/b")],
)
async def test_keys_a_filesystem_would_merge_stay_distinct(
    client: LocalFsClient, bucket: Path, first: str, second: str
) -> None:
    await client.upload_bytes("files", first, b"one")
    await client.upload_bytes("files", second, b"two")

    assert (await client.download_bytes("files", first)).data == b"one"
    assert (await client.download_bytes("files", second)).data == b"two"

    listed, total = await client.list_objects("files")
    assert total == 2
    assert sorted(obj.key for obj in listed) == sorted([first, second])


@pytest.mark.parametrize("key", ["../../escape", "/etc/passwd", "a/../../../b", "..", "x\x00y"])
async def test_no_key_reaches_outside_the_bucket(
    client: LocalFsClient, root: Path, bucket: Path, key: str
) -> None:
    await client.upload_bytes("files", key, b"inside")

    assert (await client.download_bytes("files", key)).data == b"inside"
    assert all(path.is_relative_to(bucket / "objects") for path in _files(root))


async def test_a_bucket_name_outside_the_rules_never_reaches_the_filesystem(
    client: LocalFsClient,
) -> None:
    for name in ("../up", "a/b", "UPPER", "ab", "x" * 64, "a..b", "-ab", "192.168.0.1"):
        with pytest.raises(CoreException) as refused:
            await client.bucket_exists(name)

        assert refused.value.code == "localfs_bucket_name_invalid"

    with pytest.raises(CoreException) as refused:
        LocalFsStorageConfig(bucket="../up")

    assert refused.value.code == "localfs_bucket_name_invalid"


# ....................... #


async def test_a_tag_update_rewrites_only_the_record(client: LocalFsClient, bucket: Path) -> None:
    await client.upload_bytes("files", "t.txt", b"data", tags={"a": "1"})
    [before] = _records(bucket)
    blob = next(bucket.glob(f"objects/*/{before['blob']}"))
    inode = blob.stat().st_ino

    await client.put_object_tags("files", "t.txt", {"b": "2"})

    [after] = _records(bucket)
    assert after == {**before, "tags": {"b": "2"}}
    assert blob.stat().st_ino == inode
    assert (await client.head_object("files", "t.txt")).tags == {"b": "2"}

    with pytest.raises(CoreException) as missing:
        await client.put_object_tags("files", "never.txt", {"b": "2"})

    assert missing.value.kind is ExceptionKind.NOT_FOUND


async def test_an_overwrite_unlinks_the_old_blob(client: LocalFsClient, bucket: Path) -> None:
    await client.upload_bytes("files", "o.txt", b"first")
    await client.upload_bytes("files", "o.txt", b"second")

    [record] = _records(bucket)
    blobs = [path for path in _files(bucket) if path.suffix not in (".json", ".lock")]

    assert [path.name for path in blobs] == [record["blob"]]


async def test_delete_leaves_no_file_behind(client: LocalFsClient, bucket: Path) -> None:
    await client.upload_bytes("files", "d.txt", b"data")
    await client.delete_object("files", "d.txt")
    await client.delete_object("files", "d.txt")

    assert _files(bucket) == []
    assert not await client.object_exists("files", "d.txt")


async def test_files_are_private_to_the_owner(client: LocalFsClient, bucket: Path) -> None:
    await client.upload_bytes("files", "p.txt", b"data")

    for path in bucket.rglob("*"):
        mode = stat.S_IMODE(path.stat().st_mode)
        assert mode == (0o700 if path.is_dir() else 0o600), path


async def test_a_copy_is_independent_of_its_source(client: LocalFsClient, bucket: Path) -> None:
    await client.upload_bytes(
        "files", "src.txt", b"v1", content_type="text/plain", metadata={"m": "1"}, tags={"t": "1"}
    )
    await client.copy_object("files", "src.txt", "dst.txt")
    await client.upload_bytes("files", "src.txt", b"v2")
    await client.delete_object("files", "src.txt")

    copied = await client.head_object("files", "dst.txt")

    assert (await client.download_bytes("files", "dst.txt")).data == b"v1"
    assert (copied.content_type, copied.metadata, copied.tags) == ("text/plain", {"m": "1"}, {"t": "1"})

    with pytest.raises(CoreException) as missing:
        await client.copy_object("files", "src.txt", "other.txt")

    assert missing.value.kind is ExceptionKind.NOT_FOUND


# ....................... #


async def test_conditional_writes(client: LocalFsClient, bucket: Path) -> None:
    await client.upload_bytes("files", "c.txt", b"v1")
    etag = (await client.head_object("files", "c.txt")).etag

    async def complete(*, if_match: str | None = None, create_only: bool = False) -> None:
        upload = await client.create_multipart_upload("files", "c.txt")
        await client.upload_multipart_part(
            "files", "c.txt", upload_id=upload, part_number=1, data=b"v2"
        )
        await client.complete_multipart_upload(
            "files",
            "c.txt",
            upload_id=upload,
            parts=[ObjectStoragePartInfo(part_number=1)],
            if_match=if_match,
            create_only=create_only,
        )

    for refused_write in ({"if_match": "0" * 64}, {"create_only": True}):
        with pytest.raises(CoreException) as refused:
            await complete(**refused_write)  # type: ignore[arg-type]

        assert refused.value.code == OVERWRITE_PRECONDITION_FAILED_CODE

    assert (await client.download_bytes("files", "c.txt")).data == b"v1"
    # A refused write leaves no blob behind.
    assert len([p for p in _files(bucket / "objects") if p.suffix not in (".json", ".lock")]) == 1

    await complete(if_match=f'"{etag}"')
    assert (await client.download_bytes("files", "c.txt")).data == b"v2"

    with pytest.raises(CoreException) as contradictory:
        await client.complete_multipart_upload(
            "files", "c.txt", upload_id="0" * 32, parts=[], if_match=etag, create_only=True
        )

    assert contradictory.value.kind is ExceptionKind.CONFIGURATION


async def test_ranges(client: LocalFsClient, bucket: Path) -> None:
    await client.upload_bytes("files", "r.txt", b"0123456789", content_type="text/plain")
    etag = (await client.head_object("files", "r.txt")).etag

    body, content_range, total = await client.download_range_bytes(
        "files", "r.txt", start=2, end=4, if_match=etag
    )
    assert (body.data, content_range, total) == (b"234", "bytes 2-4/10", 10)

    body, content_range, _ = await client.download_range_bytes("files", "r.txt", start=8, end=99)
    assert (body.data, content_range) == (b"89", "bytes 8-9/10")

    with pytest.raises(CoreException) as past_end:
        await client.download_range_bytes("files", "r.txt", start=10)

    assert past_end.value.code == RANGE_NOT_SATISFIABLE_CODE

    with pytest.raises(CoreException) as replaced:
        await client.download_range_bytes("files", "r.txt", start=0, if_match="0" * 64)

    assert replaced.value.code == READ_PRECONDITION_FAILED_CODE


async def test_conditional_downloads(client: LocalFsClient, bucket: Path) -> None:
    await client.upload_bytes("files", "g.txt", b"data")
    head = await client.head_object("files", "g.txt")

    assert await client.download_bytes_conditional("files", "g.txt", if_none_match=head.etag) is None
    assert await client.download_bytes_conditional(
        "files", "g.txt", if_modified_since=head.last_modified
    ) is None

    changed = await client.download_bytes_conditional("files", "g.txt", if_none_match="other")
    older = await client.download_bytes_conditional(
        "files", "g.txt", if_modified_since=head.last_modified - timedelta(seconds=1)
    )
    assert changed is not None and changed.data == b"data"
    assert older is not None and older.data == b"data"


# ....................... #


async def test_a_missing_bucket(client: LocalFsClient) -> None:
    assert not await client.bucket_exists("absent")

    for call in (
        client.list_objects("absent"),
        client.upload_bytes("absent", "k", b"x"),
        client.create_multipart_upload("absent", "k"),
        client.list_multipart_uploads("absent", "k"),
    ):
        with pytest.raises(CoreException) as refused:
            await call

        assert refused.value.kind is ExceptionKind.CONFIGURATION

    with pytest.raises(CoreException) as missing:
        await client.head_object("absent", "k")

    assert missing.value.kind is ExceptionKind.NOT_FOUND


async def test_multipart_sessions(client: LocalFsClient, bucket: Path) -> None:
    upload = await client.create_multipart_upload("files", "m.bin")
    other = await client.create_multipart_upload("files", "elsewhere.bin")
    await client.upload_multipart_part("files", "m.bin", upload_id=upload, part_number=2, data=b"cd")
    await client.upload_multipart_part("files", "m.bin", upload_id=upload, part_number=1, data=b"xx")
    await client.upload_multipart_part("files", "m.bin", upload_id=upload, part_number=1, data=b"ab")

    parts = await client.list_multipart_parts("files", "m.bin", upload_id=upload)
    assert [(part.part_number, part.size) for part in parts] == [(1, 2), (2, 2)]
    assert await client.list_multipart_uploads("files", "m.bin") == [upload]

    for refused, kind in (
        (client.upload_multipart_part("files", "m.bin", upload_id="../x", part_number=1, data=b""), ExceptionKind.NOT_FOUND),
        (client.list_multipart_parts("files", "elsewhere.bin", upload_id=upload), ExceptionKind.NOT_FOUND),
        (client.upload_multipart_part("files", "m.bin", upload_id=upload, part_number=0, data=b""), ExceptionKind.VALIDATION),
        (
            client.complete_multipart_upload(
                "files", "m.bin", upload_id=upload, parts=[ObjectStoragePartInfo(part_number=3)]
            ),
            ExceptionKind.VALIDATION,
        ),
    ):
        with pytest.raises(CoreException) as caught:
            await refused

        assert caught.value.kind is kind

    await client.complete_multipart_upload(
        "files",
        "m.bin",
        upload_id=upload,
        parts=parts,
        content_type="application/x-test",
        metadata={"m": "1"},
    )

    head = await client.head_object("files", "m.bin")
    assert (await client.download_bytes("files", "m.bin")).data == b"abcd"
    assert (head.content_type, head.metadata) == ("application/x-test", {"m": "1"})
    assert await client.list_multipart_uploads("files", "m.bin") == []

    await client.abort_multipart_upload("files", "elsewhere.bin", upload_id=other)
    await client.abort_multipart_upload("files", "elsewhere.bin", upload_id=other)
    assert not (bucket / "uploads" / other).exists()


async def test_presigned_urls_are_refused(client: LocalFsClient, bucket: Path) -> None:
    week = timedelta(days=7)

    for call in (
        client.presign_download_url("files", "k", expires_in=week),
        client.presign_upload_url("files", "k", expires_in=week),
        client.presign_multipart_part("files", "k", upload_id="u", part_number=1, expires_in=week),
    ):
        with pytest.raises(CoreException) as refused:
            await call

        assert refused.value.code == "localfs_presign_unsupported"


# ....................... #


def test_the_root_must_be_absolute(root: Path) -> None:
    with pytest.raises(CoreException) as refused:
        LocalFsClient(root="relative/store")

    assert refused.value.code == "localfs_root_invalid"


async def test_startup_refuses_a_root_that_is_not_a_writable_directory(root: Path) -> None:
    (root / "file").write_text("")

    for path in (root / "missing", root / "file"):
        client = LocalFsClient(root=path)

        with pytest.raises(CoreException) as refused:
            await client.startup()

        assert refused.value.code == "localfs_root_invalid"
        assert (await client.health())[1] is False


@pytest.mark.skipif(_AS_ROOT, reason="root writes through any mode")
async def test_startup_refuses_a_read_only_root(root: Path) -> None:
    root.chmod(0o500)

    try:
        with pytest.raises(CoreException) as refused:
            await LocalFsClient(root=root).startup()

        assert refused.value.code == "localfs_root_invalid"

    finally:
        root.chmod(0o700)


@pytest.mark.skipif(_AS_ROOT, reason="root writes through any mode")
async def test_a_failed_file_operation_is_an_infrastructure_error(
    client: LocalFsClient, bucket: Path
) -> None:
    bucket.chmod(0o500)

    try:
        with pytest.raises(CoreException) as failed:
            await client.upload_bytes("files", "k", b"x")

    finally:
        bucket.chmod(0o700)

    assert failed.value.kind is ExceptionKind.INFRASTRUCTURE
    assert failed.value.code == "localfs_io_failed"


async def test_startup_and_health_on_a_good_root(client: LocalFsClient) -> None:
    await client.startup()

    assert await client.health() == ("ok", True)

    async with client.client() as same:
        assert same is client

    await client.close()


def test_a_platform_without_posix_locks_is_refused(
    root: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(disk, "_HAS_FCNTL", False)

    with pytest.raises(CoreException) as refused:
        LocalFsClient(root=root)

    assert refused.value.kind is ExceptionKind.CONFIGURATION
    assert refused.value.code == "localfs_posix_required"


# ....................... #


async def test_the_sweep_reaps_only_orphans(client: LocalFsClient, bucket: Path) -> None:
    await client.upload_bytes("files", "kept.txt", b"kept")
    [record] = _records(bucket)
    objects = next(bucket.glob(f"objects/*/{record['blob']}")).parent
    digest = record["blob"].split(".")[0]

    unnamed = bucket / "objects" / "ff"
    unnamed.mkdir()
    orphans = [
        objects / f"{digest}.{_ID}",  # a blob no record names
        objects / f"{digest}.{_ID}.tmp",  # a blob temp a writer never renamed
        objects / f"{digest}.json.{_ID}.tmp",  # a record temp a writer never replaced
        unnamed / f"{'f' * 64}.{_ID}",  # a blob of an object with no record at all
    ]

    for orphan in orphans:
        orphan.write_bytes(b"orphan")

    assert disk.sweep(client.root) == 4
    assert all(not orphan.exists() for orphan in orphans)
    assert not (unnamed / f"{'f' * 64}.lock").exists()
    assert (await client.download_bytes("files", "kept.txt")).data == b"kept"


async def test_the_sweep_touches_only_files_it_named(root: Path) -> None:
    # A root pointed at a directory something else also uses: a git checkout's loose objects
    # and another app's media share the "<dir>/objects/<x>/<file>" shape.
    digest = "ab" + "0" * 62
    foreign = [
        root / ".git" / "objects" / "ab" / ("c" * 38),
        root / "media" / "objects" / "photos" / "holiday.jpg",
        root / "Upper" / "objects" / "ab" / f"{digest}.{_ID}",  # not a bucket name
        root / "files" / "objects" / "cd" / f"{digest}.{_ID}",  # not its digest's directory
        root / "files" / "objects" / "ab" / f"{digest}.data",  # not a name this store gives
        root / "files" / "uploads" / _ID / "1",  # an unfinished upload
    ]

    for path in foreign:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"theirs")

    assert disk.sweep(root) == 0
    assert all(path.read_bytes() == b"theirs" for path in foreign)
    assert sorted(path.name for path in (root / "files" / "objects" / "ab").iterdir()) == [
        f"{digest}.data"
    ]


async def test_listing_reads_records_and_windows_by_key(client: LocalFsClient, bucket: Path) -> None:
    for key in ("b/2", "a/1", "b/1", "c"):
        await client.upload_bytes("files", key, b"x", tags={"k": key})

    listed, total = await client.list_objects("files", prefix="b/", limit=1, offset=1)

    assert total == 2
    assert [(obj.key, obj.tags) for obj in listed] == [("b/2", {"k": "b/2"})]


async def test_wired_ports_round_trip(client: LocalFsClient, bucket: Path) -> None:
    from forze.application.contracts.storage import UploadedObject

    query, command = ports(client, "files")
    stored = await command.upload(UploadedObject(filename="doc.txt", data=b"hello"))

    assert (await query.download(stored.key)).data == b"hello"
    assert (await query.head(stored.key)).etag == hashlib.sha256(b"hello").hexdigest()


# ....................... #
# Symlinks: every directory level below the root must be a real directory.


@pytest.fixture
def elsewhere(tmp_path: Path) -> Path:
    path = tmp_path / "elsewhere"
    path.mkdir()

    return path


async def test_a_symlinked_bucket_is_refused(
    client: LocalFsClient, root: Path, elsewhere: Path
) -> None:
    (root / "files").symlink_to(elsewhere, target_is_directory=True)

    assert not await client.bucket_exists("files")

    for call in (
        client.upload_bytes("files", "k", b"x"),
        client.list_objects("files"),
        client.create_bucket("files"),
        client.create_multipart_upload("files", "k"),
    ):
        with pytest.raises(CoreException) as refused:
            await call

        assert refused.value.code == "localfs_not_a_directory"

    assert list(elsewhere.rglob("*")) == []


@pytest.mark.parametrize("level", ["objects", "hh", "uploads"])
async def test_a_symlinked_directory_inside_a_bucket_is_refused_on_write(
    client: LocalFsClient, bucket: Path, elsewhere: Path, level: str
) -> None:
    digest = hashlib.sha256(b"k").hexdigest()
    link = {
        "objects": bucket / "objects",
        "hh": bucket / "objects" / digest[:2],
        "uploads": bucket / "uploads",
    }[level]
    link.parent.mkdir(parents=True, exist_ok=True)
    link.symlink_to(elsewhere, target_is_directory=True)

    write = (
        client.create_multipart_upload("files", "k")
        if level == "uploads"
        else client.upload_bytes("files", "k", b"x")
    )

    with pytest.raises(CoreException) as refused:
        await write

    assert refused.value.kind is ExceptionKind.CONFIGURATION
    assert refused.value.code == "localfs_not_a_directory"
    assert list(elsewhere.rglob("*")) == []


async def test_reads_never_follow_a_symlink(
    client: LocalFsClient, bucket: Path, tmp_path: Path
) -> None:
    secret = tmp_path / "secret.txt"
    secret.write_bytes(b"outside the root")
    await client.upload_bytes("files", "k", b"inside")
    [record] = _records(bucket)
    blob = next(bucket.glob(f"objects/*/{record['blob']}"))
    blob.unlink()
    blob.symlink_to(secret)

    with pytest.raises(CoreException) as refused:
        await client.download_bytes("files", "k")

    assert refused.value.kind is ExceptionKind.INFRASTRUCTURE


async def test_the_sweep_never_descends_through_a_symlink(root: Path, tmp_path: Path) -> None:
    digest = "ab" + "0" * 62
    leftover = f"{digest}.{_ID}"
    outside = tmp_path / "outside"

    for target in (outside / "bucket", outside / "objects", outside / "hh"):
        (target / "objects" / "ab").mkdir(parents=True)
        (target / "objects" / "ab" / leftover).write_bytes(b"theirs")
        (target / "ab").mkdir()
        (target / "ab" / leftover).write_bytes(b"theirs")

    (root / "linked").symlink_to(outside / "bucket", target_is_directory=True)
    (root / "files").mkdir()
    (root / "files" / "objects").symlink_to(outside / "objects" / "objects", target_is_directory=True)
    (root / "other" / "objects").mkdir(parents=True)
    (root / "other" / "objects" / "ab").symlink_to(outside / "hh" / "ab", target_is_directory=True)

    assert disk.sweep(root) == 0
    assert sorted(p.read_bytes() for p in outside.rglob(leftover)) == [b"theirs"] * 6


def _snapshot(path: Path) -> dict[str, bytes]:
    return {str(p.relative_to(path)): p.read_bytes() for p in path.rglob("*") if p.is_file()}


@pytest.mark.parametrize("level", ["bucket", "objects", "hh", "uploads", "upload"])
async def test_every_call_refuses_a_directory_moved_behind_a_symlink(
    client: LocalFsClient, bucket: Path, elsewhere: Path, level: str
) -> None:
    await client.upload_bytes("files", "k", b"x")
    upload_id = await client.create_multipart_upload("files", "k")
    await client.upload_multipart_part("files", "k", upload_id=upload_id, part_number=1, data=b"p")
    digest = hashlib.sha256(b"k").hexdigest()
    moved = {
        "bucket": bucket,
        "objects": bucket / "objects",
        "hh": bucket / "objects" / digest[:2],
        "uploads": bucket / "uploads",
        "upload": bucket / "uploads" / upload_id,
    }[level]
    target = elsewhere / "moved"
    moved.rename(target)
    moved.symlink_to(target, target_is_directory=True)
    before = _snapshot(target)

    part = [ObjectStoragePartInfo(part_number=1)]
    on_objects = {
        "download": lambda: client.download_bytes("files", "k"),
        "head": lambda: client.head_object("files", "k"),
        "tags": lambda: client.put_object_tags("files", "k", {"a": "b"}),
        "delete": lambda: client.delete_object("files", "k"),
        "upload": lambda: client.upload_bytes("files", "k", b"y"),
    }
    on_upload = {
        "part": lambda: client.upload_multipart_part(
            "files", "k", upload_id=upload_id, part_number=2, data=b"q"
        ),
        "parts": lambda: client.list_multipart_parts("files", "k", upload_id=upload_id),
        "complete": lambda: client.complete_multipart_upload(
            "files", "k", upload_id=upload_id, parts=part
        ),
        "abort": lambda: client.abort_multipart_upload("files", "k", upload_id=upload_id),
    }
    calls = {
        "bucket": {
            **on_objects,
            **on_upload,
            "list": lambda: client.list_objects("files"),
            "uploads": lambda: client.list_multipart_uploads("files", "k"),
        },
        "objects": {**on_objects, "list": lambda: client.list_objects("files")},
        "hh": on_objects,
        "uploads": {
            **on_upload,
            "uploads": lambda: client.list_multipart_uploads("files", "k"),
            "create": lambda: client.create_multipart_upload("files", "k"),
        },
        "upload": on_upload,
    }[level]

    for name, call in calls.items():
        with pytest.raises(CoreException) as refused:
            await call()

        assert refused.value.code == "localfs_not_a_directory", name

    assert _snapshot(target) == before


@pytest.mark.skipif(_AS_ROOT, reason="root reads through any mode")
async def test_the_sweep_skips_what_it_cannot_read(client: LocalFsClient, root: Path) -> None:
    # Another user's directories in a shared root: startup must not fail on them.
    digest = "ab" + "0" * 62
    orphan = root / "files" / "objects" / "ab" / f"{digest}.{_ID}"
    unopenable = orphan.with_name(f"{orphan.name}.tmp")
    unreadable = [root / "theirs", root / "files" / "objects" / "cd", unopenable]

    for path in [*unreadable[:2], orphan.parent]:
        path.mkdir(parents=True)

    for path in (orphan, unreadable[2]):
        path.write_bytes(b"orphan")

    for path in unreadable:
        path.chmod(0)

    try:
        assert disk.sweep(root) == 1
        assert not orphan.exists()
        assert unopenable.exists()

        # A listing that cannot see every object fails rather than answer short.
        with pytest.raises(CoreException) as failed:
            await client.list_objects("files")

        assert failed.value.code == "localfs_io_failed"

    finally:
        for path in unreadable:
            path.chmod(0o700)


async def test_object_exists_answers_only_for_a_present_or_missing_object(
    client: LocalFsClient, root: Path, bucket: Path, elsewhere: Path
) -> None:
    await client.upload_bytes("files", "k", b"x")

    assert await client.object_exists("files", "k")
    assert not await client.object_exists("files", "absent")

    # Any other refusal is not an answer of "missing".
    (root / "linked").symlink_to(elsewhere, target_is_directory=True)

    with pytest.raises(CoreException) as refused:
        await client.object_exists("linked", "k")

    assert refused.value.code == "localfs_not_a_directory"


async def test_completing_an_upload_with_no_parts_is_refused(
    client: LocalFsClient, bucket: Path
) -> None:
    upload_id = await client.create_multipart_upload("files", "k")

    with pytest.raises(CoreException) as refused:
        await client.complete_multipart_upload("files", "k", upload_id=upload_id, parts=[])

    assert refused.value.kind is ExceptionKind.VALIDATION
    assert not await client.object_exists("files", "k")


async def test_a_bucket_nothing_was_written_to_lists_empty(
    client: LocalFsClient, bucket: Path
) -> None:
    assert await client.list_objects("files") == ([], 0)
    assert await client.list_multipart_uploads("files", "k") == []
    assert list(bucket.iterdir()) == []


async def test_a_crashed_delete_leaves_a_lock_that_reads_as_missing(
    client: LocalFsClient, bucket: Path
) -> None:
    # A delete that died after unlinking the record leaves the lock file alone.
    await client.upload_bytes("files", "k", b"x")
    record = next(bucket.glob("objects/*/*.json"))
    lock = record.with_suffix(".lock")
    record.unlink()

    for call in (
        client.head_object("files", "k"),
        client.put_object_tags("files", "k", {"a": "b"}),
    ):
        with pytest.raises(CoreException) as missing:
            await call

        assert missing.value.kind is ExceptionKind.NOT_FOUND

    await client.delete_object("files", "k")

    assert not lock.exists()


async def test_a_record_whose_blob_is_gone_is_a_damaged_store_not_a_missing_object(
    client: LocalFsClient, bucket: Path
) -> None:
    await client.upload_bytes("files", "k", b"x")
    [record] = _records(bucket)
    next(bucket.glob(f"objects/*/{record['blob']}")).unlink()

    with pytest.raises(CoreException) as failed:
        await client.download_bytes("files", "k")

    assert failed.value.code == "localfs_io_failed"
