"""The on-disk format of a directory store. Every function here blocks.

``<root>/<bucket>/objects/<hh>/<digest>.json`` is an object's record, where ``<digest>`` is the
SHA-256 of its key and ``<hh>`` the digest's first two characters. Beside it,
``<digest>.<blob id>`` is the immutable blob the record names and ``<digest>.lock`` the file
writers and readers ``flock``. The key is a field of the record and never part of a path, so no
key can alias another, collide on a case-insensitive filesystem, or reach outside the root.
Unfinished multipart uploads live under ``<root>/<bucket>/uploads/<upload id>/``.

The record is the commit point. A writer streams a new blob into a temp file it holds an
exclusive ``flock`` on, renames it, then, under the object's exclusive lock, replaces the record
and unlinks the previous blob. A crash leaves an orphan blob or a temp file, never a torn object,
and :func:`sweep` reaps orphans without touching a live writer's files.
"""

import hashlib
import json
import os
import re
import shutil
import stat
from collections.abc import Iterable, Iterator, Mapping, Sequence
from pathlib import Path
from typing import Any, BinaryIO, Final

import attrs

from forze.application.integrations.storage.client import overwrite_precondition_failed
from forze.base.exceptions import CoreException, ExceptionKind, exc
from forze.base.primitives import utcnow, uuid7

try:
    import fcntl

    _HAS_FCNTL = True

except ModuleNotFoundError:  # pragma: no cover - not POSIX
    _HAS_FCNTL = False

# ----------------------- #

Record = dict[str, Any]
"""An object's record: key, blob, size, etag, content_type, metadata, tags, last_modified."""

_CHUNK: Final = 1024 * 1024

_BUCKET: Final = re.compile(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]")
_IPV4: Final = re.compile(r"\d+\.\d+\.\d+\.\d+")
_UPLOAD_ID: Final = re.compile(r"[0-9a-f]{32}")
_LEFTOVER: Final = re.compile(r"([0-9a-f]{64})\.(?:[0-9a-f]{32}(?:\.tmp)?|json\.[0-9a-f]{32}\.tmp)")
"""A blob, a blob's temp or a record's temp, by the names this module gives them."""

# ....................... #


def require_posix() -> None:
    """Refuse a platform without POSIX advisory locks, which every write serializes on.

    :raises CoreException: ``configuration`` (``localfs_posix_required``).
    """

    if not _HAS_FCNTL:
        raise exc.configuration(
            "A directory store needs POSIX advisory locks (fcntl), which this platform does not "
            "have.",
            code="localfs_posix_required",
        )


# ....................... #


def _is_bucket_name(name: str) -> bool:
    return bool(_BUCKET.fullmatch(name)) and ".." not in name and not _IPV4.fullmatch(name)


def check_bucket_name(bucket: str) -> None:
    """Refuse a bucket name outside S3's bucket naming rules.

    3-63 characters from ``a-z 0-9 . -``, starting and ending with a letter or digit, no two
    adjacent periods, not an IPv4 address. Checked before the name touches the filesystem, so a
    name resolved per tenant cannot reach outside the root either.

    :raises CoreException: ``configuration`` (``localfs_bucket_name_invalid``).
    """

    if not _is_bucket_name(bucket):
        raise exc.configuration(
            f"{bucket!r} is not a valid bucket name: use 3-63 characters from a-z, 0-9, '.' and "
            "'-', starting and ending with a letter or digit, with no '..', not an IP address.",
            code="localfs_bucket_name_invalid",
        )


def bucket_dir(root: Path, bucket: str) -> Path:
    """*bucket*'s directory under *root*, once :func:`check_bucket_name` passes it."""

    check_bucket_name(bucket)

    return root / bucket


def make_bucket(bucket: Path) -> None:
    """Create a bucket's directory if it is missing.

    :raises CoreException: ``configuration`` (``localfs_not_a_directory``) when something other
        than a real directory, a symlink included, is already there.
    """

    _mkdir(bucket)


def is_bucket(bucket: Path) -> bool:
    """Whether *bucket* is a real directory; a symlink to one is not."""

    try:
        return stat.S_ISDIR(os.lstat(bucket).st_mode)

    except FileNotFoundError:
        return False


# ....................... #


@attrs.frozen
class _Object:
    """Where one key's files live."""

    dir: Path
    digest: str

    @classmethod
    def of(cls, bucket: Path, key: str) -> "_Object":
        """*key*'s files under *bucket*, refusing a symlink at any directory level on the way."""

        digest = hashlib.sha256(key.encode()).hexdigest()
        obj = cls(dir=bucket / "objects" / digest[:2], digest=digest)
        _refuse_links(bucket, obj.dir.parent, obj.dir)

        return obj

    @property
    def record(self) -> Path:
        return self.dir / f"{self.digest}.json"

    @property
    def lock(self) -> Path:
        return self.dir / f"{self.digest}.lock"


@attrs.frozen
class _Blob:
    """A blob renamed into place, still under its writer's ``flock`` while *fd* is open."""

    fd: int
    name: str
    size: int
    etag: str


# ....................... #


def _missing(key: str) -> CoreException:
    return exc.not_found(f"No object at {key!r}.")


def _require_bucket(bucket: Path) -> None:
    if not is_bucket(bucket):
        _refuse_links(bucket)

        raise exc.configuration(f"Directory store bucket {bucket.name!r} not found.")


def _not_a_directory(path: Path) -> CoreException:
    return exc.configuration(
        f"Directory store path {str(path)!r} is not a real directory. Every level below the root "
        "must be one, never a symlink; to keep the store on another disk, point the root there.",
        code="localfs_not_a_directory",
    )


def _refuse_links(*paths: Path) -> None:
    """Refuse any of *paths*, shallowest first, that exists as anything but a real directory."""

    for path in paths:
        try:
            mode = os.lstat(path).st_mode

        except FileNotFoundError:
            continue

        if not stat.S_ISDIR(mode):
            raise _not_a_directory(path)


def _entries(directory: Path, *, dirs: bool) -> list[Path]:
    """The real subdirectories, or else the regular files, of *directory*; never what a symlink
    points at. Empty when *directory* is missing."""

    try:
        with os.scandir(directory) as entries:
            return [
                Path(entry.path)
                for entry in entries
                if (entry.is_dir if dirs else entry.is_file)(follow_symlinks=False)
            ]

    except FileNotFoundError:
        return []


def _unlink(path: Path) -> None:
    path.unlink(missing_ok=True)


def _fsync_dir(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)

    try:
        os.fsync(fd)

    finally:
        os.close(fd)


def _mkdir(path: Path) -> None:
    """Create *path* ``0700`` if missing, and ``fsync`` its parent so the entry survives a crash."""

    try:
        path.mkdir(mode=0o700)

    except FileExistsError:
        if not is_bucket(path):
            raise _not_a_directory(path) from None

        return

    _fsync_dir(path.parent)


def _write_new(path: Path, data: bytes) -> None:
    """Create *path* ``0600``, write *data* and ``fsync`` it."""

    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)

    try:
        with open(fd, "wb", closefd=False) as out:
            out.write(data)

        os.fsync(fd)

    finally:
        os.close(fd)


def _open(path: Path) -> BinaryIO:
    """Open *path* for reading; a symlink fails with ``ELOOP`` rather than being followed."""

    return open(os.open(path, os.O_RDONLY | os.O_NOFOLLOW), "rb")


def _read(path: Path) -> Record | None:
    try:
        source = _open(path)

    except FileNotFoundError:
        return None

    with source:
        record: Record = json.load(source)

    return record


def _chunks(source: BinaryIO) -> Iterator[bytes]:
    return iter(lambda: source.read(_CHUNK), b"")


# ....................... #


def _lock(path: Path, operation: int, *, create: bool = True) -> int:
    """A descriptor holding ``flock`` *operation* on the file at *path*.

    Delete unlinks a lock file while holding it, so a lock taken on a file that is no longer at
    *path* is dropped and taken again on the one there now.

    :raises FileNotFoundError: without *create*, when no file is at *path*.
    :raises BlockingIOError: when *operation* carries ``LOCK_NB`` and the lock is held.
    """

    flags = os.O_RDWR | os.O_NOFOLLOW | (os.O_CREAT if create else 0)

    while True:
        fd = os.open(path, flags, 0o600)

        try:
            fcntl.flock(fd, operation)

            if os.stat(path, follow_symlinks=False).st_ino == os.fstat(fd).st_ino:
                return fd

        except FileNotFoundError:
            pass

        except BaseException:
            os.close(fd)
            raise

        os.close(fd)


# ....................... #


def _write_blob(obj: _Object, chunks: Iterable[bytes]) -> _Blob:
    """Stream *chunks* into a new blob under an exclusive ``flock``, ``fsync`` and rename it.

    The caller closes :attr:`_Blob.fd` once the record naming the blob has committed or the
    write is abandoned; until then the sweep leaves the blob alone.
    """

    _mkdir(obj.dir.parent)
    _mkdir(obj.dir)

    while True:
        name = f"{obj.digest}.{uuid7().hex}"
        temp = obj.dir / f"{name}.tmp"
        fd = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        fcntl.flock(fd, fcntl.LOCK_EX)

        # A sweep can take the lock between the create and the flock and reap the file.
        if os.fstat(fd).st_nlink:
            break

        os.close(fd)

    try:
        digest = hashlib.sha256()
        size = 0

        with open(fd, "wb", closefd=False) as out:
            for chunk in chunks:
                out.write(chunk)
                digest.update(chunk)
                size += len(chunk)

        os.fsync(fd)
        os.rename(temp, obj.dir / name)
        _fsync_dir(obj.dir)

    except BaseException:
        os.close(fd)
        _unlink(temp)
        _unlink(obj.dir / name)
        raise

    return _Blob(fd=fd, name=name, size=size, etag=f'"{digest.hexdigest()}"')


# ....................... #


def _land(path: Path, data: bytes) -> None:
    """Put *data* at *path* whole or not at all, and durably once this returns: a temp file
    beside it, ``fsync``, ``os.replace``, then an ``fsync`` of the directory."""

    temp = path.with_name(f"{path.name}.{uuid7().hex}.tmp")

    try:
        _write_new(temp, data)
        os.replace(temp, path)

    except BaseException:
        _unlink(temp)
        raise

    _fsync_dir(path.parent)


def _land_record(obj: _Object, record: Record) -> None:
    """Replace *obj*'s record (see :func:`_land`)."""

    _land(obj.record, json.dumps(record).encode())


# ....................... #


def _commit(
    obj: _Object,
    key: str,
    blob: _Blob,
    *,
    content_type: str,
    metadata: Mapping[str, str],
    tags: Mapping[str, str],
    if_match: str | None = None,
    create_only: bool = False,
) -> None:
    """Point *obj*'s record at *blob*, under the object's exclusive lock, then unlink the old blob.

    *if_match* requires the current record's ETag, *create_only* no current record; a refused
    write unlinks *blob* and raises ``not_found`` or the overwrite-precondition ``conflict``.
    """

    lock = _lock(obj.lock, fcntl.LOCK_EX)

    try:
        current = _read(obj.record)
        refusal: CoreException | None = None

        if if_match is not None and current is None:
            refusal = _missing(key)

        elif (
            if_match is not None
            and current is not None
            and current["etag"].strip('"') != if_match.strip('"')
        ) or (create_only and current is not None):
            refusal = overwrite_precondition_failed(key)

        if refusal is not None:
            _unlink(obj.dir / blob.name)
            raise refusal

        _land_record(
            obj,
            {
                "key": key,
                "blob": blob.name,
                "size": blob.size,
                "etag": blob.etag,
                "content_type": content_type,
                "metadata": dict(metadata),
                "tags": dict(tags),
                "last_modified": utcnow().isoformat(),
            },
        )

        if current is not None:
            _unlink(obj.dir / current["blob"])

    finally:
        os.close(lock)


# ....................... #


def put(
    bucket: Path,
    key: str,
    chunks: Iterable[bytes],
    *,
    content_type: str,
    metadata: Mapping[str, str],
    tags: Mapping[str, str],
    if_match: str | None = None,
    create_only: bool = False,
) -> None:
    """Write the object at *key* (see :func:`_commit` for the conditions)."""

    _require_bucket(bucket)
    obj = _Object.of(bucket, key)
    blob = _write_blob(obj, chunks)

    try:
        _commit(
            obj,
            key,
            blob,
            content_type=content_type,
            metadata=metadata,
            tags=tags,
            if_match=if_match,
            create_only=create_only,
        )

    finally:
        os.close(blob.fd)


# ....................... #


def head(bucket: Path, key: str) -> Record:
    """The record at *key*. Read without a lock: a record is only ever replaced whole.

    :raises CoreException: ``not_found``.
    """

    record = _read(_Object.of(bucket, key).record)

    if record is None:
        raise _missing(key)

    return record


# ....................... #


def open_object(bucket: Path, key: str) -> tuple[Record, BinaryIO]:
    """The record at *key* and its blob, opened without a lock.

    Blobs are immutable and an overwrite or delete unlinks one only after replacing or removing
    the record, so a blob gone between the record read and the open means a newer record: read
    it again. Taking no lock keeps a stream of readers from holding off writers, which ``flock``
    would let them do. The open file keeps serving its version after an overwrite.

    :raises CoreException: ``not_found``.
    :raises FileNotFoundError: when the record names a blob nothing replaced, a damaged store.
    """

    path = _Object.of(bucket, key).record
    record = _read(path)

    while record is not None:
        try:
            return record, _open(path.parent / record["blob"])

        except FileNotFoundError:
            fresh = _read(path)

            if fresh is not None and fresh["blob"] == record["blob"]:
                raise

            record = fresh

    raise _missing(key)


# ....................... #


def set_tags(bucket: Path, key: str, tags: Mapping[str, str]) -> None:
    """Replace the tags of the object at *key*; the blob is untouched.

    :raises CoreException: ``not_found``.
    """

    obj = _Object.of(bucket, key)

    try:
        lock = _lock(obj.lock, fcntl.LOCK_EX, create=False)

    except FileNotFoundError:
        raise _missing(key) from None

    try:
        record = _read(obj.record)

        if record is None:
            raise _missing(key)

        _land_record(obj, {**record, "tags": dict(tags)})

    finally:
        os.close(lock)


# ....................... #


def delete(bucket: Path, key: str) -> None:
    """Delete the object at *key*, its blob and its lock file; a missing object is a no-op."""

    obj = _Object.of(bucket, key)

    try:
        lock = _lock(obj.lock, fcntl.LOCK_EX, create=False)

    except FileNotFoundError:
        return

    try:
        record = _read(obj.record)

        if record is not None:
            os.unlink(obj.record)
            _fsync_dir(obj.dir)
            _unlink(obj.dir / record["blob"])

        _unlink(obj.lock)

    finally:
        os.close(lock)


# ....................... #


def copy(bucket: Path, src_key: str, dst_key: str) -> None:
    """Copy the object at *src_key* to *dst_key*, bytes, content type, metadata and tags.

    :raises CoreException: ``not_found`` for a missing source.
    """

    record, source = open_object(bucket, src_key)
    dst = _Object.of(bucket, dst_key)

    with source:
        blob = _write_blob(dst, _chunks(source))

    try:
        _commit(
            dst,
            dst_key,
            blob,
            content_type=record["content_type"],
            metadata=record["metadata"],
            tags=record["tags"],
        )

    finally:
        os.close(blob.fd)


# ....................... #


def list_records(bucket: Path, prefix: str) -> list[Record]:
    """Every record whose key starts with *prefix*, sorted by key: one read per object.

    :raises CoreException: ``configuration`` for a missing bucket.
    """

    _require_bucket(bucket)
    objects = bucket / "objects"
    _refuse_links(objects)
    records = [
        record
        for prefix_dir in _entries(objects, dirs=True)
        for path in _entries(prefix_dir, dirs=False)
        if path.suffix == ".json"
        and (record := _read(path)) is not None
        and record["key"].startswith(prefix)
    ]

    return sorted(records, key=lambda record: str(record["key"]))


# ....................... #


def _upload_dir(bucket: Path, key: str, upload_id: str) -> Path:
    if _UPLOAD_ID.fullmatch(upload_id):
        upload = bucket / "uploads" / upload_id
        _refuse_links(bucket, upload.parent, upload)
        stored = _read(upload / "upload.json")

        if stored is not None and stored["key"] == key:
            return upload

    raise exc.not_found(f"No upload {upload_id!r} for {key!r}.")


def create_upload(bucket: Path, key: str) -> str:
    """Open a multipart upload for *key* and return its id.

    :raises CoreException: ``configuration`` for a missing bucket.
    """

    _require_bucket(bucket)
    upload_id = uuid7().hex
    upload = bucket / "uploads" / upload_id
    _mkdir(upload.parent)
    _mkdir(upload)
    _land(upload / "upload.json", json.dumps({"key": key}).encode())

    return upload_id


def put_part(bucket: Path, key: str, upload_id: str, part_number: int, data: bytes) -> str:
    """Store one part, replacing an earlier upload of the same number; returns its SHA-256.

    :raises CoreException: ``validation`` for a part number below 1; ``not_found`` for an
        unknown upload.
    """

    if part_number < 1:
        raise exc.validation(f"Multipart part_number must be >= 1, got {part_number}")

    upload = _upload_dir(bucket, key, upload_id)
    _land(upload / str(part_number), data)

    return hashlib.sha256(data).hexdigest()


def list_parts(bucket: Path, key: str, upload_id: str) -> list[tuple[int, int]]:
    """``(part number, size)`` of every stored part, by number.

    :raises CoreException: ``not_found`` for an unknown upload.
    """

    upload = _upload_dir(bucket, key, upload_id)

    return sorted(
        (int(part.name), part.lstat().st_size)
        for part in _entries(upload, dirs=False)
        if part.name.isdigit()
    )


def list_uploads(bucket: Path, key: str) -> list[str]:
    """The ids of the unfinished uploads targeting exactly *key*.

    :raises CoreException: ``configuration`` for a missing bucket.
    """

    _require_bucket(bucket)
    uploads = bucket / "uploads"
    _refuse_links(uploads)

    return sorted(
        upload.name
        for upload in _entries(uploads, dirs=True)
        if (_read(upload / "upload.json") or {}).get("key") == key
    )


def complete_upload(
    bucket: Path,
    key: str,
    upload_id: str,
    part_numbers: Sequence[int],
    *,
    content_type: str,
    metadata: Mapping[str, str],
    if_match: str | None,
    create_only: bool,
) -> None:
    """Concatenate the parts, in the order given, into a new blob, commit it, drop the upload.

    :raises CoreException: ``not_found`` for an unknown upload; ``validation`` for a part never
        uploaded; whatever :func:`_commit` refuses with.
    """

    upload = _upload_dir(bucket, key, upload_id)
    paths = [upload / str(number) for number in part_numbers]

    if missing := [
        number for number, path in zip(part_numbers, paths, strict=True) if not path.is_file()
    ]:
        raise exc.validation(f"Parts {missing} of upload {upload_id!r} were never uploaded.")

    def chunks() -> Iterator[bytes]:
        for path in paths:
            with _open(path) as part:
                yield from _chunks(part)

    put(
        bucket,
        key,
        chunks(),
        content_type=content_type,
        metadata=metadata,
        tags={},
        if_match=if_match,
        create_only=create_only,
    )
    shutil.rmtree(upload, ignore_errors=True)


def abort_upload(bucket: Path, key: str, upload_id: str) -> None:
    """Drop an unfinished upload and its parts; an unknown one is a no-op."""

    try:
        upload = _upload_dir(bucket, key, upload_id)

    except CoreException as refused:
        if refused.kind is ExceptionKind.NOT_FOUND:
            return

        raise

    shutil.rmtree(upload, ignore_errors=True)


# ....................... #


def sweep(root: Path) -> int:
    """Reap the orphan blobs and temp files crashed writers left under every bucket of *root*.

    Only files this module names are touched: under a directory with a valid bucket name, in the
    ``<hh>`` directory their digest names, with a blob's or a temp's name, and never through a
    symlink. A root shared with anything else keeps its files. A file is reaped only once its
    ``flock`` is taken without waiting, so a live writer's blob, in this process or another, is
    skipped; then only if the object's record, read under the object's exclusive lock, does not
    name it. That lock is not waited for either: an object mid-write is left for the next sweep.
    A file that cannot be examined is left too. Unfinished uploads are left for their abort.

    :returns: How many files were reaped.
    """

    reaped = 0

    for bucket in _entries(root, dirs=True):
        if not _is_bucket_name(bucket.name):
            continue

        for path in _leftovers(bucket):
            try:
                reaped += _reap_if_orphan(path)

            except OSError:
                continue

    return reaped


def _leftovers(bucket: Path) -> Iterator[Path]:
    """The files under *bucket* named as a blob or a temp in the ``<hh>`` their digest names,
    skipping what sits behind a symlink or in a directory that cannot be read."""

    objects = bucket / "objects"

    try:
        prefix_dirs = _entries(objects, dirs=True) if is_bucket(objects) else []

    except OSError:
        return

    for prefix_dir in prefix_dirs:
        try:
            files = _entries(prefix_dir, dirs=False)

        except OSError:
            continue

        for path in files:
            if (name := _LEFTOVER.fullmatch(path.name)) and prefix_dir.name == name[1][:2]:
                yield path


def _reap_if_orphan(path: Path) -> bool:
    """Reap *path* if it is an orphan; an :class:`OSError`, such as the file having gone since
    the listing, is the caller's to skip."""

    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)

    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)

        except BlockingIOError:
            return False

        obj = _Object(dir=path.parent, digest=path.name.split(".", 1)[0])

        try:
            lock = _lock(obj.lock, fcntl.LOCK_EX | fcntl.LOCK_NB)

        except BlockingIOError:
            return False

        try:
            record = _read(obj.record)

            if record is not None and record["blob"] == path.name:
                return False

            _unlink(path)

            # A delete that crashed after unlinking the record leaves an empty lock file, which
            # nothing here reaps: it costs an inode and is reused by the next write of that key.
            if record is None:
                _unlink(obj.lock)

            return True

        finally:
            os.close(lock)

    finally:
        os.close(fd)
