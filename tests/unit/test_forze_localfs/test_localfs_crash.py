"""Crashes and races across processes: an object is absent or whole, never torn.

Each writer here is a real child process that dies by ``SIGKILL`` at a chosen step of the
write, or parks there, so nothing it holds is released the polite way.
"""

from __future__ import annotations

import hashlib
import os
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest

from forze.application.contracts.storage import OVERWRITE_PRECONDITION_FAILED_CODE
from forze.base.exceptions import CoreException
from forze_localfs.kernel import disk

# ----------------------- #

_PREAMBLE = """
import os, signal, sys, time
from pathlib import Path
from forze.base.exceptions import CoreException
from forze_localfs.kernel import disk

bucket = Path(sys.argv[1])
land = disk._land_record


def wait_for(name):
    while not (bucket.parent / name).exists():
        time.sleep(0.005)


def put(data, **conditions):
    disk.put(bucket, "k", [data], content_type="text/plain", metadata={}, tags={}, **conditions)
"""

_DIE_BEFORE_RECORD = """
disk._land_record = lambda *a, **k: os.kill(os.getpid(), signal.SIGKILL)
put(b"v2" * 4096)
"""

_DIE_AFTER_RECORD = """
def land_then_die(*a, **k):
    land(*a, **k)
    os.kill(os.getpid(), signal.SIGKILL)

disk._land_record = land_then_die
put(b"v2" * 4096)
"""

_PARK = """
step = sys.argv[2]
original = getattr(disk, step)

def park(*a, **k):
    (bucket.parent / "ready").touch()
    wait_for("go")
    return original(*a, **k)

setattr(disk, step, park)
put(b"new")
"""

_RACE = """
def slow(*a, **k):
    time.sleep(0.3)
    land(*a, **k)

disk._land_record = slow
name = sys.argv[2]
(bucket.parent / f"ready-{name}").touch()
wait_for("go")

try:
    put(name.encode(), if_match=sys.argv[3])
    print("won")
except CoreException as error:
    print(error.code)
"""


@pytest.fixture
def bucket(tmp_path: Path) -> Path:
    path = tmp_path / "store" / "files"
    path.mkdir(parents=True)

    return path


Spawn = Callable[..., "subprocess.Popen[str]"]


@pytest.fixture
def spawn() -> Iterator[Spawn]:
    """Start ``_PREAMBLE + script`` in a child; whatever is still running at teardown is killed."""

    children: list[subprocess.Popen[str]] = []

    def start(script: str, *args: object) -> subprocess.Popen[str]:
        child = subprocess.Popen(
            [sys.executable, "-c", _PREAMBLE + script, *map(str, args)],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            start_new_session=True,
        )
        children.append(child)

        return child

    yield start

    for child in children:
        if child.poll() is None:
            os.killpg(child.pid, signal.SIGKILL)
            child.wait()


def _wait_for(path: Path, child: subprocess.Popen[str]) -> None:
    deadline = time.monotonic() + 60

    while not path.exists():
        if child.poll() is not None:
            pytest.fail(f"child exited early: {child.stderr.read() if child.stderr else ''}")

        if time.monotonic() > deadline:
            pytest.fail(f"child never reached {path.name}")

        time.sleep(0.005)


def _put(bucket: Path, data: bytes) -> None:
    disk.put(bucket, "k", [data], content_type="text/plain", metadata={}, tags={})


def _read(bucket: Path) -> bytes:
    record, blob = disk.open_object(bucket, "k")

    with blob:
        data = blob.read()

    # Whole: the bytes are exactly the version the record names.
    assert record["etag"] == f'"{hashlib.sha256(data).hexdigest()}"'

    return data


def _blobs(bucket: Path) -> list[str]:
    return sorted(
        path.name for path in bucket.glob("objects/*/*") if path.suffix not in (".json", ".lock")
    )


# ....................... #


@pytest.mark.parametrize("before", [None, b"v1"], ids=["new", "overwrite"])
def test_a_writer_killed_before_its_record_leaves_the_old_object(
    bucket: Path, spawn: Spawn, before: bytes | None
) -> None:
    if before is not None:
        _put(bucket, before)

    child = spawn(_DIE_BEFORE_RECORD, bucket)
    assert child.wait(timeout=60) == -signal.SIGKILL

    if before is None:
        with pytest.raises(CoreException):
            _read(bucket)

    else:
        assert _read(bucket) == before

    assert len(_blobs(bucket)) == (1 if before is None else 2)
    assert disk.sweep(bucket.parent) == 1

    if before is None:
        assert list(bucket.glob("objects/*/*")) == []

    else:
        assert _read(bucket) == before
        assert len(_blobs(bucket)) == 1


def test_a_writer_killed_after_its_record_leaves_the_new_object(bucket: Path, spawn: Spawn) -> None:
    _put(bucket, b"v1")

    child = spawn(_DIE_AFTER_RECORD, bucket)
    assert child.wait(timeout=60) == -signal.SIGKILL

    assert _read(bucket) == b"v2" * 4096
    assert len(_blobs(bucket)) == 2
    assert disk.sweep(bucket.parent) == 1
    assert _read(bucket) == b"v2" * 4096
    assert len(_blobs(bucket)) == 1


@pytest.mark.parametrize("before", [None, b"old"], ids=["new", "overwrite"])
@pytest.mark.parametrize(
    "step",
    # Parked before the object lock, only the blob's own flock protects it; parked holding the
    # object lock, a sweep must not wait for it either.
    ["_commit", "_land_record"],
)
def test_a_sweep_skips_a_writer_parked_between_rename_and_record(
    bucket: Path, spawn: Spawn, before: bytes | None, step: str
) -> None:
    if before is not None:
        _put(bucket, before)

    child = spawn(_PARK, bucket, step)
    _wait_for(bucket.parent / "ready", child)
    parked = _blobs(bucket)

    # The renamed blob, no record naming it yet, and a sweep in this other process.
    assert len(parked) == (1 if before is None else 2)
    assert disk.sweep(bucket.parent) == 0
    assert _blobs(bucket) == parked

    (bucket.parent / "go").touch()
    assert child.wait(timeout=60) == 0, child.stderr.read() if child.stderr else ""

    assert _read(bucket) == b"new"
    assert len(_blobs(bucket)) == 1


def test_two_processes_racing_a_conditional_overwrite_one_wins(bucket: Path, spawn: Spawn) -> None:
    _put(bucket, b"v0")
    etag = disk.head(bucket, "k")["etag"]

    children = {name: spawn(_RACE, bucket, name, etag) for name in ("left", "right")}

    for name, child in children.items():
        _wait_for(bucket.parent / f"ready-{name}", child)

    (bucket.parent / "go").touch()
    outcomes = {name: child.communicate(timeout=60)[0].strip() for name, child in children.items()}

    assert sorted(outcomes.values()) == sorted([OVERWRITE_PRECONDITION_FAILED_CODE, "won"])

    [winner] = [name for name, outcome in outcomes.items() if outcome == "won"]
    assert _read(bucket) == winner.encode()
    assert len(_blobs(bucket)) == 1


def test_readers_racing_overwrites_never_find_the_blob_missing(bucket: Path) -> None:
    _put(bucket, b"v0")
    stop = threading.Event()
    failures: list[BaseException] = []
    reads = [0]

    def write() -> None:
        version = 0

        while not stop.is_set():
            version += 1
            _put(bucket, f"v{version}".encode() * 64)

    def read() -> None:
        while not stop.is_set():
            try:
                _read(bucket)
                reads[0] += 1

            except BaseException as failure:
                failures.append(failure)
                stop.set()

    threads = [threading.Thread(target=write)] + [threading.Thread(target=read) for _ in range(4)]

    for thread in threads:
        thread.start()

    time.sleep(1.5)
    stop.set()

    for thread in threads:
        thread.join(timeout=30)

    assert failures == []
    assert reads[0] > 0


def test_a_temp_reaped_before_its_writer_locks_it_is_replaced(
    bucket: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A sweep can take a fresh temp's flock in the instant between its create and its writer's
    # flock, and reap it. The writer must notice and start another, not write into the void.
    temps = disk._Object.of(bucket, "k").dir
    flock = disk.fcntl.flock
    reaped: list[Path] = []

    def reap_then_lock(fd: int, operation: int) -> None:
        if not reaped:
            reaped.extend(temps.glob("*.tmp"))

            for temp in reaped:
                temp.unlink()

        flock(fd, operation)

    monkeypatch.setattr(disk.fcntl, "flock", reap_then_lock)
    _put(bucket, b"data")

    assert reaped
    assert _read(bucket) == b"data"


def test_a_read_does_not_wait_for_a_writer(bucket: Path) -> None:
    # Readers take no lock, so a stream of them can never hold off an overwrite; equally, a
    # writer or delete holding the object never holds off a read.
    _put(bucket, b"v1")
    held = disk._lock(disk._Object.of(bucket, "k").lock, disk.fcntl.LOCK_EX)
    read: list[bytes] = []

    try:
        reader = threading.Thread(target=lambda: read.append(_read(bucket)), daemon=True)
        reader.start()
        reader.join(timeout=10)

        assert read == [b"v1"]

    finally:
        os.close(held)


def test_an_upload_and_its_parts_are_durable_once_acknowledged(
    bucket: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A host crash after the call returns must not lose what it wrote: each new directory entry
    # is fsynced into its directory once the file is in place.
    synced: list[tuple[Path, list[str]]] = []
    fsync_dir = disk._fsync_dir

    def spy(path: Path) -> None:
        synced.append((path, sorted(entry.name for entry in path.iterdir())))
        fsync_dir(path)

    monkeypatch.setattr(disk, "_fsync_dir", spy)

    upload_id = disk.create_upload(bucket, "k")
    upload = bucket / "uploads" / upload_id
    assert (upload, ["upload.json"]) in synced

    synced.clear()
    disk.put_part(bucket, "k", upload_id, 1, b"part")
    assert (upload, ["1", "upload.json"]) in synced


def _files(bucket: Path) -> dict[str, bytes]:
    return {
        str(path.relative_to(bucket)): path.read_bytes()
        for path in bucket.rglob("*")
        if path.is_file()
    }


@pytest.mark.parametrize("failing", ["rename", "directory fsync"])
def test_a_blob_write_that_fails_leaves_nothing_behind(
    bucket: Path, monkeypatch: pytest.MonkeyPatch, failing: str
) -> None:
    _put(bucket, b"v1")  # every directory exists now, so the next write's only fsync is its own
    before = _files(bucket)

    def boom(*_: object) -> None:
        raise OSError("disk gone")

    if failing == "rename":
        monkeypatch.setattr(disk.os, "rename", boom)

    else:
        monkeypatch.setattr(disk, "_fsync_dir", boom)

    with pytest.raises(OSError, match="disk gone"):
        _put(bucket, b"v2")

    monkeypatch.undo()

    assert _files(bucket) == before
    assert _read(bucket) == b"v1"


def test_a_record_that_fails_to_land_leaves_no_temp(
    bucket: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _put(bucket, b"v1")
    before = _files(bucket)

    def boom(*_: object) -> None:
        raise OSError("disk gone")

    monkeypatch.setattr(disk.os, "replace", boom)

    with pytest.raises(OSError, match="disk gone"):
        disk.set_tags(bucket, "k", {"a": "b"})

    monkeypatch.undo()

    assert _files(bucket) == before


@pytest.mark.parametrize("swap", ["unlinked", "replaced"])
def test_a_lock_taken_on_a_file_no_longer_at_its_path_is_taken_again(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, swap: str
) -> None:
    # A delete unlinks the lock file while holding it; a writer that was waiting on that file
    # gets a lock nobody else will ever contend for, and must take the one at the path instead.
    path = tmp_path / "k.lock"
    path.touch()
    flock = disk.fcntl.flock
    swapped: list[int] = []

    def swap_then_lock(fd: int, operation: int) -> None:
        if not swapped:
            swapped.append(fd)
            path.unlink()

            if swap == "replaced":
                path.touch()

        flock(fd, operation)

    monkeypatch.setattr(disk.fcntl, "flock", swap_then_lock)
    fd = disk._lock(path, disk.fcntl.LOCK_EX)

    try:
        assert swapped
        assert os.fstat(fd).st_ino == os.stat(path).st_ino

    finally:
        os.close(fd)
