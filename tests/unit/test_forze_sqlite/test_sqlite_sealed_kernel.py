"""The sealed-file kernel the SQLite documents and counters share: payload, refs, format, probe,
one transaction at a time."""

from __future__ import annotations

import asyncio
import gc
import inspect
import os
import signal
import sqlite3
import stat
import subprocess
import sys
import textwrap
import threading
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from enum import StrEnum
from ipaddress import IPv4Address
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest

from forze.application.contracts.crypto import BytesCipherPort, KeyRef, StaticKeyDirectory
from forze.application.contracts.crypto.deps import KeyringDepKey
from forze.application.execution import CryptoDepsModule
from forze.base.exceptions import CoreException, ExceptionKind
from forze.testing import context_from_modules
from forze_kms.local import LockableKeyManagement
from forze_mock import MockDepsModule
from forze_sqlite import SqliteClient
from forze_sqlite.kernel.payload import decode_payload, encode_payload
from forze_sqlite.kernel.sealed import SealedFile, id_ref, ref_id, token_ref

# ----------------------- #

MASTER = {"k1": bytes(range(32))}


class Colour(StrEnum):
    RED = "red"


def _keys(master: dict[str, bytes] | None = None) -> tuple[LockableKeyManagement, BytesCipherPort]:
    kms = LockableKeyManagement()
    kms.unlock(dict(master or MASTER))
    ctx = context_from_modules(
        MockDepsModule(),
        CryptoDepsModule(kms=kms, directory=StaticKeyDirectory(KeyRef(key_id="k1"))),
    )

    return kms, ctx.deps.provide(KeyringDepKey)


class _File(SealedFile):
    schema = ("CREATE TABLE things (k TEXT PRIMARY KEY, v TEXT) WITHOUT ROWID",)


def _file(client: SqliteClient, name: str = "state") -> _File:
    return client.store(name, _File, lambda path: _File(client=client, path=path))


async def _rows(file: _File) -> list[tuple[str, str]]:
    return await file.fetch(
        lambda conn: conn.execute("SELECT k, v FROM things ORDER BY k").fetchall()
    )


def _put(k: str, v: str = "x") -> Any:
    return lambda conn: conn.execute("INSERT INTO things VALUES (?, ?)", (k, v))


# ....................... #


def test_payload_round_trips_every_stored_type() -> None:
    mapping = {
        "id": uuid4(),
        "at": datetime(2026, 12, 3, 10, 0, tzinfo=UTC),
        "naive": datetime(2026, 12, 3, 10, 0),
        "day": date(2026, 12, 3),
        "clock": time(10, 30),
        "span": timedelta(days=1, seconds=5, microseconds=7),
        "amount": Decimal("12.50"),
        "raw": b"\x00\xff",
        "tags": {"a", "b"},
        "frozen": frozenset({1}),
        "pair": (1, "a"),
        "nested": {"$": 1},
        "only": {"$": [1, 2], "other": True},
        "keyed": {1: "one", uuid4(): [None]},
        "list": [{"x": Decimal("1")}, None, 1.5, True],
        "text": "plain",
    }

    assert decode_payload(encode_payload(mapping)) == mapping
    assert decode_payload(encode_payload({"c": Colour.RED})) == {"c": "red"}


@pytest.mark.parametrize(
    "payload",
    [
        b"[1]",
        b'{"a": {"$": ["zz", 1]}}',
        b'{"a": {"$": 1}}',
        b'{"a": {"$": ["o", [1]]}}',
        b'{"a": {"$": ["u", 5]}}',
        b'{"a": {"$": ["n", "x"]}}',
        b'{"a": {"$": ["td", [1e308, 0, 0]]}}',
        b'{"a": {"$": ["tp", "ab"]}}',
        b'{"a": {"$": ["s", "ab"]}}',
        b'{"a": {"$": ["fs", "ab"]}}',
        b'{"a": {"$": ["m", ["ab"]]}}',
        b'{"a": {"$": ["m", {"ab": 1}]}}',
        b'{"a": {"$": ["n", 5]}}',
        b'{"a": {"$": ["td", [1, 2, 3, 4]]}}',
        b'{"a": {"$": ["td", [true, 0, 0]]}}',
    ],
)
def test_a_payload_it_did_not_write_is_refused(payload: bytes) -> None:
    with pytest.raises(ValueError):
        decode_payload(payload)


def test_a_deeply_nested_payload_is_refused_as_malformed() -> None:
    payload = b'{"a":' + b"[" * 5000 + b"0" + b"]" * 5000 + b"}"

    limit = sys.getrecursionlimit()
    sys.setrecursionlimit(len(inspect.stack(0)) + 100)
    try:
        with pytest.raises(ValueError):
            decode_payload(payload)
    finally:
        sys.setrecursionlimit(limit)


def test_an_empty_container_tag_still_decodes() -> None:
    mapping = {"tp": (), "s": set(), "fs": frozenset(), "m": {1: "a"}, "e": {}}

    assert decode_payload(encode_payload(mapping)) == mapping
    assert decode_payload(b'{"m": {"$": ["m", []]}}') == {"m": {}}


def test_a_token_tells_none_from_empty_and_where_parts_split() -> None:
    key = bytes(32)

    assert token_ref(key, "s", None) != token_ref(key, "s", "")
    assert token_ref(key, "ab", "c") != token_ref(key, "a", "bc")
    assert token_ref(key, "s", "x") == token_ref(key, "s", "x")
    assert token_ref(key, "s", "x") != token_ref(bytes(range(32)), "s", "x")
    assert len(token_ref(key, "s", "x")) == 32


def test_an_id_ref_reads_back_only_under_its_key_and_spec() -> None:
    key, record = bytes(32), uuid4()
    ref = id_ref(key, "sessions", record)

    assert len(ref) == 32
    assert record.bytes not in ref
    assert id_ref(key, "sessions", record) == ref
    assert ref_id(key, "sessions", ref) == record

    with pytest.raises(Exception):
        ref_id(key, "passkeys", ref)

    with pytest.raises(Exception):
        ref_id(bytes(range(32)), "sessions", ref)


# ....................... #


async def test_a_new_file_is_private_at_format_one_with_its_key_sealed(tmp_path: Path) -> None:
    kms, cipher = _keys()
    client = SqliteClient(directory=tmp_path)
    key = await _file(client).ready(cipher, kms)
    await client.close()

    path = tmp_path / "state.db"
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    assert key not in path.read_bytes()

    with sqlite3.connect(path) as conn:
        assert conn.execute("PRAGMA user_version").fetchone() == (1,)

    again = SqliteClient(directory=tmp_path)
    assert await _file(again).ready(cipher, kms) == key, "the key outlives the process"
    await again.close()


async def test_a_file_sealed_under_a_recreated_key_file_is_refused_untouched(
    tmp_path: Path,
) -> None:
    kms, cipher = _keys()
    client = SqliteClient(directory=tmp_path)
    file = _file(client)
    await file.ready(cipher, kms)
    async with file.transaction():
        await file.run(_put("a"))
    await client.close()
    sealed = (tmp_path / "state.db").read_bytes()

    other_kms, other = _keys({"k1": bytes(range(1, 33))})
    second = SqliteClient(directory=tmp_path)

    with pytest.raises(CoreException) as refused:
        await _file(second).ready(other, other_kms)

    assert refused.value.code == "sqlite_store_unopenable"
    assert refused.value.kind is ExceptionKind.UNAVAILABLE
    assert str(tmp_path / "state.db") in str(refused.value)
    await second.close()
    assert (tmp_path / "state.db").read_bytes() == sealed
    assert sorted(p.name for p in tmp_path.iterdir()) == ["state.db"]


async def test_a_file_sealed_under_a_key_the_directory_does_not_name_is_unopenable(
    tmp_path: Path,
) -> None:
    kms, cipher = _keys()
    client = SqliteClient(directory=tmp_path)
    file = _file(client)
    await file.ready(cipher, kms)
    async with file.transaction():
        await file.run(_put("a"))
    await client.close()
    path = tmp_path / "state.db"
    before = path.read_bytes()

    other_kms = LockableKeyManagement()
    other_kms.unlock({"k1": bytes(range(32)), "k2": bytes(range(2, 34))})
    ctx = context_from_modules(
        MockDepsModule(),
        CryptoDepsModule(kms=other_kms, directory=StaticKeyDirectory(KeyRef(key_id="k2"))),
    )
    other = ctx.deps.provide(KeyringDepKey)
    second = SqliteClient(directory=tmp_path)

    with pytest.raises(CoreException) as refused:
        await _file(second).ready(other, other_kms)

    assert refused.value.code == "sqlite_store_unopenable"
    assert refused.value.kind is ExceptionKind.UNAVAILABLE
    assert str(path) in str(refused.value)
    await second.close()
    assert path.read_bytes() == before


async def test_a_file_of_a_newer_format_is_refused_untouched(tmp_path: Path) -> None:
    path = tmp_path / "state.db"
    tmp_path.chmod(0o700)

    with sqlite3.connect(path) as conn:
        conn.execute("PRAGMA user_version = 2")
    conn.close()
    path.chmod(0o600)
    before = path.read_bytes()
    kms, cipher = _keys()
    client = SqliteClient(directory=tmp_path)

    with pytest.raises(CoreException) as refused:
        await _file(client).ready(cipher, kms)

    assert refused.value.code == "sqlite_store_newer"
    assert refused.value.kind is ExceptionKind.CONFIGURATION
    await client.close()
    assert path.read_bytes() == before


@pytest.mark.parametrize(
    "content",
    [b"not a database at all, just bytes" * 200],
    ids=["garbage"],
)
async def test_a_damaged_file_is_refused_untouched(tmp_path: Path, content: bytes) -> None:
    path = tmp_path / "state.db"
    tmp_path.chmod(0o700)
    path.write_bytes(content)
    path.chmod(0o600)
    kms, cipher = _keys()
    client = SqliteClient(directory=tmp_path)

    with pytest.raises(CoreException) as refused:
        await _file(client).ready(cipher, kms)

    assert refused.value.code == "sqlite_store_unopenable"
    await client.close()
    assert path.read_bytes() == content


async def test_a_file_holding_tables_but_no_format_is_refused(tmp_path: Path) -> None:
    path = tmp_path / "state.db"
    tmp_path.chmod(0o700)

    with sqlite3.connect(path) as conn:
        conn.execute("CREATE TABLE other (x)")
    conn.close()
    path.chmod(0o600)
    kms, cipher = _keys()
    client = SqliteClient(directory=tmp_path)

    with pytest.raises(CoreException) as refused:
        await _file(client).ready(cipher, kms)

    assert refused.value.code == "sqlite_store_unopenable"
    await client.close()


# ....................... #


async def test_locked_keys_refuse_with_the_keyrings_error_and_unlocking_reopens(
    tmp_path: Path,
) -> None:
    kms, cipher = _keys()
    client = SqliteClient(directory=tmp_path)
    file = _file(client)
    key = await file.ready(cipher, kms)

    kms.lock()

    with pytest.raises(CoreException) as refused:
        await file.ready(cipher, kms)

    assert refused.value.code == "core.crypto.locked"

    kms.unlock(dict(MASTER))
    assert await file.ready(cipher, kms) == key
    await client.close()


async def test_keys_locked_from_the_start_refuse_on_a_new_file(tmp_path: Path) -> None:
    kms, cipher = _keys()
    kms.lock()
    client = SqliteClient(directory=tmp_path)

    with pytest.raises(CoreException) as refused:
        await _file(client).ready(cipher, kms)

    assert refused.value.code == "core.crypto.locked"
    await client.close()


async def test_a_lock_while_the_probe_runs_makes_the_next_call_probe_again(tmp_path: Path) -> None:
    kms, cipher = _keys()
    client = SqliteClient(directory=tmp_path)
    file = _file(client)
    await file.ready(cipher, kms)
    await client.close()

    second = SqliteClient(directory=tmp_path)
    file = _file(second)
    calls: list[int] = []

    class LockingMidway:
        async def encrypt(self, plaintext: bytes, **kw: Any) -> bytes:
            return await cipher.encrypt(plaintext, **kw)

        async def decrypt(self, blob: bytes, *, aad: bytes = b"", tenant: Any = None) -> bytes:
            calls.append(1)
            opened = await cipher.decrypt(blob, aad=aad, tenant=tenant)

            if len(calls) == 1:
                kms.lock()
                kms.unlock(dict(MASTER))

            return opened

    await file.ready(LockingMidway(), kms)  # type: ignore[arg-type]
    await file.ready(LockingMidway(), kms)  # type: ignore[arg-type]
    assert len(calls) == 2, "a key opened across a lock is not kept"
    await file.ready(LockingMidway(), kms)  # type: ignore[arg-type]
    assert len(calls) == 2
    await second.close()


async def test_a_second_process_is_refused_as_busy(tmp_path: Path) -> None:
    kms, cipher = _keys()
    client = SqliteClient(directory=tmp_path)
    await _file(client).ready(cipher, kms)

    script = textwrap.dedent(
        f"""
        import sqlite3, sys
        conn = sqlite3.connect({str(tmp_path / "state.db")!r}, timeout=0)
        try:
            conn.execute("BEGIN EXCLUSIVE")
        except sqlite3.OperationalError as error:
            sys.exit(3 if error.sqlite_errorcode & 0xFF == sqlite3.SQLITE_BUSY else 4)
        sys.exit(0)
        """
    )
    done = subprocess.run([sys.executable, "-c", script], timeout=60, start_new_session=True)
    assert done.returncode == 3, "the holding connection keeps the file to itself"

    # This process holds it, so a second client here is refused the same way.
    other = SqliteClient(directory=tmp_path)

    with pytest.raises(CoreException) as refused:
        await _file(other).ready(cipher, kms)

    assert refused.value.code == "sqlite_store_busy"
    assert refused.value.kind is ExceptionKind.UNAVAILABLE
    await other.close()
    await client.close()


# ....................... #


async def test_a_transaction_commits_and_an_error_rolls_it_back(tmp_path: Path) -> None:
    client = SqliteClient(directory=tmp_path)
    file = _file(client)
    await file.ready(*_keys()[::-1])

    async with file.transaction():
        await file.run(_put("a"))

    with pytest.raises(RuntimeError):
        async with file.transaction():
            await file.run(_put("b"))
            raise RuntimeError

    assert [k for k, _ in await _rows(file)] == ["a"]
    await client.close()


async def test_a_nested_scope_is_a_savepoint_undone_on_its_own(tmp_path: Path) -> None:
    client = SqliteClient(directory=tmp_path)
    file = _file(client)
    await file.ready(*_keys()[::-1])

    async with file.transaction():
        await file.run(_put("a"))

        with pytest.raises(RuntimeError):
            async with file.transaction():
                await file.run(_put("b"))
                assert file.in_transaction()
                raise RuntimeError

        async with file.transaction():
            await file.run(_put("c"))

        assert [k for k, _ in await _rows(file)] == ["a", "c"], "reads inside see the writes"

    assert [k for k, _ in await _rows(file)] == ["a", "c"]
    await client.close()


async def test_a_read_only_root_refuses_a_write_and_the_next_root_writes(tmp_path: Path) -> None:
    client = SqliteClient(directory=tmp_path)
    file = _file(client)
    await file.ready(*_keys()[::-1])

    reads: list[list[tuple[str, str]]] = []

    with pytest.raises(CoreException) as refused:
        async with file.transaction(read_only=True):
            reads.append(await _rows(file))
            await file.run(_put("a"))

    assert reads == [[]], "the root opened and a read ran inside it"
    assert refused.value.code == "sqlite_read_only"
    assert refused.value.kind is ExceptionKind.PRECONDITION

    async with file.transaction():
        await file.run(_put("b"))

    assert [k for k, _ in await _rows(file)] == ["b"]
    await client.close()


async def test_transactions_run_one_at_a_time(tmp_path: Path) -> None:
    client = SqliteClient(directory=tmp_path)
    file = _file(client)
    await file.ready(*_keys()[::-1])
    order: list[str] = []
    first_open = asyncio.Event()
    release = asyncio.Event()

    async def first() -> None:
        async with file.transaction():
            order.append("first begins")
            await file.run(_put("a", "first"))
            first_open.set()
            await release.wait()
            order.append("first commits")

    async def second() -> None:
        await first_open.wait()

        async with file.transaction():
            order.append("second begins")
            await file.run(_put("b", "second"))

    async def outside_read() -> list[tuple[str, str]]:
        await first_open.wait()
        return await _rows(file)

    tasks = [asyncio.create_task(first()), asyncio.create_task(second())]
    read = asyncio.create_task(outside_read())
    await first_open.wait()
    await asyncio.sleep(0.05)
    assert order == ["first begins"], "the second waits for the first to commit"
    assert not read.done(), "a read outside waits rather than see uncommitted rows"
    release.set()
    await asyncio.gather(*tasks)

    assert order == ["first begins", "first commits", "second begins"]
    # Committed rows only, whichever of the two waiters the lock let in first.
    assert await read in ([("a", "first")], [("a", "first"), ("b", "second")])
    await client.close()


async def test_a_task_that_outlives_its_transaction_waits_like_any_other(tmp_path: Path) -> None:
    client = SqliteClient(directory=tmp_path)
    file = _file(client)
    await file.ready(*_keys()[::-1])
    spawned: list[asyncio.Task[None]] = []
    held = asyncio.Event()
    release = asyncio.Event()

    async def late_write() -> None:
        await held.wait()

        async with file.transaction():
            await file.run(_put("late"))

    async with file.transaction():
        # The spawned task copies this context, the open transaction included.
        spawned.append(asyncio.create_task(late_write()))

    async def hold() -> None:
        async with file.transaction():
            await file.run(_put("holder"))
            held.set()
            await release.wait()
            raise RuntimeError("rolled back")

    holder = asyncio.create_task(hold())
    await held.wait()
    await asyncio.sleep(0.05)
    assert not spawned[0].done(), "it waits instead of writing into another's transaction"
    release.set()

    with pytest.raises(RuntimeError):
        await holder

    await spawned[0]
    assert [k for k, _ in await _rows(file)] == ["late"]
    await client.close()


async def test_a_call_outside_any_transaction_waits_for_another_tasks(tmp_path: Path) -> None:
    client = SqliteClient(directory=tmp_path)
    file = _file(client)
    await file.ready(*_keys()[::-1])
    held = asyncio.Event()
    release = asyncio.Event()

    async def hold() -> None:
        async with file.transaction():
            await file.run(_put("holder"))
            held.set()
            await release.wait()
            raise RuntimeError("rolled back")

    holder = asyncio.create_task(hold())
    await held.wait()
    loose = asyncio.create_task(file.run(_put("loose")))
    await asyncio.sleep(0.05)
    assert not loose.done(), "it waits instead of writing into another's transaction"
    release.set()

    with pytest.raises(RuntimeError):
        await holder

    await loose
    assert [k for k, _ in await _rows(file)] == ["loose"]
    await client.close()


async def test_a_cancelled_transaction_rolls_back_and_frees_the_file(tmp_path: Path) -> None:
    client = SqliteClient(directory=tmp_path)
    file = _file(client)
    await file.ready(*_keys()[::-1])
    opened = asyncio.Event()

    async def stuck() -> None:
        async with file.transaction():
            await file.run(_put("a"))
            opened.set()
            await asyncio.Event().wait()

    task = asyncio.create_task(stuck())
    await opened.wait()
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task

    async with file.transaction():
        await file.run(_put("b"))

    assert [k for k, _ in await _rows(file)] == ["b"]
    await client.close()


async def test_a_driver_error_is_an_infrastructure_error(tmp_path: Path) -> None:
    client = SqliteClient(directory=tmp_path)
    file = _file(client)
    await file.ready(*_keys()[::-1])

    with pytest.raises(CoreException) as failed:
        await file.fetch(lambda conn: conn.execute("SELECT * FROM missing"))

    assert failed.value.kind is ExceptionKind.INFRASTRUCTURE
    assert failed.value.code == "sqlite_store_failed"
    await client.close()


async def test_a_negative_format_version_is_refused_untouched(tmp_path: Path) -> None:
    path = tmp_path / "state.db"
    tmp_path.chmod(0o700)

    with sqlite3.connect(path) as conn:
        conn.execute("PRAGMA user_version = -1")
    conn.close()
    path.chmod(0o600)
    before = path.read_bytes()
    client = SqliteClient(directory=tmp_path)

    with pytest.raises(CoreException) as refused:
        await _file(client).ready(*_keys()[::-1])

    assert refused.value.code == "sqlite_store_unopenable"
    await client.close()
    assert path.read_bytes() == before


async def test_a_refused_second_client_leaves_the_first_ones_lock_in_place(tmp_path: Path) -> None:
    kms, cipher = _keys()
    client = SqliteClient(directory=tmp_path)
    await _file(client).ready(cipher, kms)
    other = SqliteClient(directory=tmp_path)

    for _ in range(2):
        with pytest.raises(CoreException) as refused:
            await _file(other).ready(cipher, kms)

        assert refused.value.code == "sqlite_store_busy"

    await other.close()
    script = textwrap.dedent(
        f"""
        import sqlite3, sys
        conn = sqlite3.connect({str(tmp_path / "state.db")!r}, timeout=0)
        try:
            conn.execute("BEGIN EXCLUSIVE")
        except sqlite3.OperationalError as error:
            sys.exit(3 if error.sqlite_errorcode & 0xFF == sqlite3.SQLITE_BUSY else 4)
        sys.exit(0)
        """
    )
    done = subprocess.run([sys.executable, "-c", script], timeout=60, start_new_session=True)
    assert done.returncode == 3, "the first client still holds the file"
    await client.close()


@pytest.mark.parametrize("read_only", [False, True], ids=["root", "read_only_root"])
async def test_a_cancel_landing_while_begin_runs_leaves_the_file_usable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, read_only: bool
) -> None:
    from forze_sqlite.kernel import sealed

    client = SqliteClient(directory=tmp_path)
    file = _file(client)
    await file.ready(*_keys()[::-1])
    began, release = threading.Event(), threading.Event()
    real_begin = sealed._begin

    def slow_begin(conn: sqlite3.Connection, *args: Any) -> None:
        real_begin(conn, *args)
        began.set()
        release.wait(30)

    monkeypatch.setattr(sealed, "_begin", slow_begin)

    async def opens() -> None:
        async with file.transaction(read_only=read_only):
            await file.run(_put("never"))

    task = asyncio.create_task(opens())
    await asyncio.to_thread(began.wait, 30)
    # BEGIN ran on the worker; the caller is cancelled before the loop hands the result back.
    task.cancel()
    await asyncio.sleep(0)
    release.set()

    with pytest.raises(asyncio.CancelledError):
        await task

    monkeypatch.setattr(sealed, "_begin", real_begin)

    async with file.transaction():
        await file.run(_put("after"))

    assert [k for k, _ in await _rows(file)] == ["after"]
    assert await file.run(lambda conn: conn.in_transaction) is False
    await client.close()


async def test_a_second_task_writing_inside_one_transaction_is_refused(tmp_path: Path) -> None:
    client = SqliteClient(directory=tmp_path)
    file = _file(client)
    await file.ready(*_keys()[::-1])
    writing, release = asyncio.Event(), asyncio.Event()

    async def first() -> None:
        async with file.transaction():
            await file.run(_put("first"))
            writing.set()
            await release.wait()

    async def second() -> None:
        await writing.wait()

        async with file.transaction():
            await file.run(_put("second"))

    async with file.transaction():
        one, two = asyncio.create_task(first()), asyncio.create_task(second())

        with pytest.raises(CoreException) as refused:
            await two

        release.set()
        await one

    assert refused.value.code == "sqlite_transaction_concurrent_write"
    assert [k for k, _ in await _rows(file)] == ["first"]
    await client.close()


async def test_a_write_from_outside_an_open_savepoint_is_refused(tmp_path: Path) -> None:
    client = SqliteClient(directory=tmp_path)
    file = _file(client)
    await file.ready(*_keys()[::-1])
    opened, release = asyncio.Event(), asyncio.Event()

    async def child() -> None:
        async with file.transaction():
            await file.run(_put("child"))
            opened.set()
            await release.wait()
            raise RuntimeError("undone")

    async with file.transaction():
        task = asyncio.create_task(child())
        await opened.wait()
        assert [k for k, _ in await _rows(file)] == ["child"], "a read still runs"

        # Inside the child's savepoint, the root's write would go when the child's is undone.
        with pytest.raises(CoreException) as refused:
            await file.run(_put("root"))

        release.set()

        with pytest.raises(RuntimeError):
            await task

        await file.run(_put("after"))

    assert refused.value.code == "sqlite_transaction_concurrent_write"
    assert [k for k, _ in await _rows(file)] == ["after"]

    async def loose() -> None:
        await file.run(_put("loose"))

    async with file.transaction():
        async with file.transaction():
            await file.run(_put("savepoint"))

            with pytest.raises(CoreException) as inside:
                await asyncio.create_task(loose())

    assert inside.value.code == "sqlite_transaction_concurrent_write"
    assert [k for k, _ in await _rows(file)] == ["after", "savepoint"]
    await client.close()


async def test_the_connection_syncs_every_commit_and_holds_the_file(tmp_path: Path) -> None:
    client = SqliteClient(directory=tmp_path)
    file = _file(client)
    await file.ready(*_keys()[::-1])

    assert await file.run(lambda conn: conn.execute("PRAGMA synchronous").fetchone()) == (2,)
    assert await file.run(lambda conn: conn.execute("PRAGMA locking_mode").fetchone()) == (
        "exclusive",
    )
    await client.close()


async def test_a_task_midway_when_its_transaction_ends_cannot_open_a_root_of_its_own(
    tmp_path: Path,
) -> None:
    client = SqliteClient(directory=tmp_path)
    file = _file(client)
    await file.ready(*_keys()[::-1])
    writing, ended = asyncio.Event(), asyncio.Event()

    async def child() -> None:
        async with file.transaction():
            await file.run(_put("first"))
            writing.set()
            await ended.wait()

            # A root here would commit the rest of the call on its own.
            async with file.transaction():
                await file.run(_put("rest"))

    async with file.transaction():
        task = asyncio.create_task(child())
        await writing.wait()

    ended.set()

    with pytest.raises(CoreException) as refused:
        await task

    assert refused.value.code == "sqlite_transaction_ended"
    assert await _rows(file) == []
    await client.close()


async def test_a_savepoint_whose_caller_is_cancelled_after_its_body_still_releases(
    tmp_path: Path,
) -> None:
    client = SqliteClient(directory=tmp_path)
    file = _file(client)
    await file.ready(*_keys()[::-1])
    worker_free = threading.Event()

    async with file.transaction():
        await file.run(_put("before"))

        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.2):
                async with file.transaction():
                    await file.run(_put("in_savepoint"))
                    # Keep the one worker busy, so the RELEASE is still queued at the timeout.
                    hog = asyncio.create_task(client.run(lambda: worker_free.wait(30)))
                    await asyncio.sleep(0)

        worker_free.set()
        await hog
        await file.run(_put("after"))

    assert [k for k, _ in await _rows(file)] == ["after", "before", "in_savepoint"]
    await client.close()


def _another_process_finds_it_busy(path: Path) -> bool:
    """Whether another process is refused the file's write lock."""

    script = textwrap.dedent(
        f"""
        import sqlite3, sys
        conn = sqlite3.connect({str(path)!r}, timeout=0)
        try:
            conn.execute("BEGIN EXCLUSIVE")
        except sqlite3.OperationalError as error:
            sys.exit(3 if error.sqlite_errorcode & 0xFF == sqlite3.SQLITE_BUSY else 4)
        sys.exit(0)
        """
    )
    done = subprocess.run([sys.executable, "-c", script], timeout=60, start_new_session=True)

    return done.returncode == 3


async def test_a_second_client_through_a_hard_link_is_refused_and_the_lock_holds(
    tmp_path: Path,
) -> None:
    first_dir, second_dir = tmp_path / "first", tmp_path / "second"
    first_dir.mkdir(mode=0o700)
    second_dir.mkdir(mode=0o700)
    kms, cipher = _keys()
    first = SqliteClient(directory=first_dir)
    await _file(first).ready(cipher, kms)
    os.link(first_dir / "state.db", second_dir / "state.db")
    second = SqliteClient(directory=second_dir)

    with pytest.raises(CoreException) as refused:
        await _file(second).ready(cipher, kms)

    await second.close()
    assert refused.value.code == "sqlite_store_busy"
    assert _another_process_finds_it_busy(first_dir / "state.db"), "the first client holds it"
    await first.close()


async def test_closing_a_client_frees_its_own_file_whatever_the_directory_is_by_then(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    one, two = tmp_path / "one", tmp_path / "two"

    for directory in (one, two):
        (directory / "data").mkdir(mode=0o700, parents=True)

    kms, cipher = _keys()
    holder = SqliteClient(directory=two / "data")
    await _file(holder).ready(cipher, kms)
    monkeypatch.chdir(one)
    relative = SqliteClient(directory="data")
    await _file(relative).ready(cipher, kms)
    monkeypatch.chdir(two)
    await relative.close()

    again = SqliteClient(directory=one / "data")
    await _file(again).ready(cipher, kms)
    await again.close()
    intruder = SqliteClient(directory=two / "data")

    with pytest.raises(CoreException) as refused:
        await _file(intruder).ready(cipher, kms)

    await intruder.close()
    assert refused.value.code == "sqlite_store_busy"
    assert _another_process_finds_it_busy(two / "data" / "state.db"), "the holder holds it"
    await holder.close()


async def test_a_transaction_sqlite_rolled_back_on_its_own_refuses_what_follows(
    tmp_path: Path,
) -> None:
    client = SqliteClient(directory=tmp_path)
    file = _file(client)
    await file.ready(*_keys()[::-1])
    await file.run(
        lambda conn: conn.execute(
            f"PRAGMA max_page_count = {conn.execute('PRAGMA page_count').fetchone()[0] + 20}"
        )
    )
    big = _put("big", "x" * 400_000)

    with pytest.raises(CoreException) as lost:
        async with file.transaction():
            await file.run(_put("before"))

            # A full disk rolls the whole transaction back, not just the statement.
            with pytest.raises(CoreException) as full:
                async with file.transaction():
                    await file.run(big)

            assert full.value.code == "sqlite_store_failed"
            assert "full" in str(full.value), full.value

            with pytest.raises(CoreException) as after:
                await file.run(_put("after"))

            assert after.value.code == "sqlite_transaction_ended"

    assert lost.value.code == "sqlite_transaction_ended", "the commit says nothing was kept"
    assert await _rows(file) == []

    async with file.transaction():
        await file.run(_put("later"))

    assert [k for k, _ in await _rows(file)] == ["later"]
    await client.close()


async def test_a_task_outliving_its_transaction_probes_the_keys_like_any_other_call(
    tmp_path: Path,
) -> None:
    kms, cipher = _keys()
    client = SqliteClient(directory=tmp_path)
    file = _file(client)
    await file.ready(cipher, kms)
    ended = asyncio.Event()

    async def child() -> None:
        await ended.wait()
        await file.ready(cipher, kms)

        async with file.transaction():
            await file.run(_put("child"))

    async with file.transaction():
        task = asyncio.create_task(child())

    # Locking drops the cached key, so the child's next call probes the file again.
    kms.lock()
    kms.unlock(dict(MASTER))
    ended.set()
    await task

    assert [k for k, _ in await _rows(file)] == ["child"]
    await client.close()


async def test_a_scope_finalized_in_another_context_leaves_the_file_usable(
    tmp_path: Path,
) -> None:
    client = SqliteClient(directory=tmp_path)
    file = _file(client)
    await file.ready(*_keys()[::-1])
    reported: list[dict[str, Any]] = []
    asyncio.get_running_loop().set_exception_handler(lambda _, context: reported.append(context))

    async def abandon() -> None:
        scope = file.transaction()
        await scope.__aenter__()
        await file.run(_put("abandoned"))

    await asyncio.create_task(abandon())
    gc.collect()

    for _ in range(50):
        await asyncio.sleep(0.01)

        if not file.in_transaction() and file._current is None:
            break

    async with file.transaction():
        await file.run(_put("later"))

    asyncio.get_running_loop().set_exception_handler(None)
    assert [k for k, _ in await _rows(file)] == ["later"]
    assert not reported, reported
    await client.close()


def test_a_value_json_has_no_tag_for_is_stored_as_its_json_form() -> None:
    stored = decode_payload(
        encode_payload({"ip": IPv4Address("192.0.2.1"), "at": [IPv4Address("10.0.0.1")]})
    )

    assert stored == {"ip": "192.0.2.1", "at": ["10.0.0.1"]}


async def _sealed_file(tmp_path: Path) -> bytes:
    """A store holding one row, closed; its bytes."""

    kms, cipher = _keys()
    client = SqliteClient(directory=tmp_path)
    file = _file(client)
    await file.ready(cipher, kms)

    async with file.transaction():
        await file.run(_put("a"))

    await client.close()

    return (tmp_path / "state.db").read_bytes()


async def _refused_untouched(tmp_path: Path, reason: str) -> None:
    before = (tmp_path / "state.db").read_bytes()
    kms, cipher = _keys()
    client = SqliteClient(directory=tmp_path)

    with pytest.raises(CoreException) as refused:
        await _file(client).ready(cipher, kms)

    await client.close()
    assert refused.value.code == "sqlite_store_unopenable"
    assert refused.value.kind is ExceptionKind.UNAVAILABLE
    assert reason in refused.value.details["reason"], refused.value.details
    assert (tmp_path / "state.db").read_bytes() == before


async def test_a_file_whose_structure_check_fails_is_refused_untouched(tmp_path: Path) -> None:
    image = bytearray(await _sealed_file(tmp_path))
    # The header's freelist count, off by three: SQLite opens the file, its check does not pass.
    image[36:40] = (int.from_bytes(image[36:40], "big") + 3).to_bytes(4, "big")
    (tmp_path / "state.db").write_bytes(bytes(image))

    await _refused_untouched(tmp_path, "Freelist")


@pytest.mark.parametrize(
    "damage",
    [
        "DELETE FROM forze_store WHERE key = 'token_key'",
        "DROP TABLE forze_store",
        "ALTER TABLE forze_store RENAME COLUMN value TO sealed",
    ],
    ids=["no row", "no table", "no column"],
)
async def test_a_file_with_no_token_key_is_refused_untouched(tmp_path: Path, damage: str) -> None:
    await _sealed_file(tmp_path)

    with sqlite3.connect(tmp_path / "state.db") as conn:
        conn.execute(damage)
    conn.close()

    await _refused_untouched(tmp_path, "it holds no token key")


async def test_a_token_key_of_the_wrong_size_is_refused_untouched(tmp_path: Path) -> None:
    await _sealed_file(tmp_path)
    _, cipher = _keys()
    client = SqliteClient(directory=tmp_path)
    short = await cipher.encrypt(b"k" * 16, tenant=None, aad=_file(client).aad("token_key"))
    await client.close()

    with sqlite3.connect(tmp_path / "state.db") as conn:
        conn.execute("UPDATE forze_store SET value = ? WHERE key = 'token_key'", (short,))
    conn.close()

    await _refused_untouched(tmp_path, "its token key is malformed")


async def test_a_store_another_process_holds_is_refused_busy(tmp_path: Path) -> None:
    await _sealed_file(tmp_path)
    holder = subprocess.Popen(
        [
            sys.executable,
            "-c",
            textwrap.dedent(
                f"""
                import sqlite3, sys, time
                conn = sqlite3.connect({str(tmp_path / "state.db")!r}, isolation_level=None)
                conn.execute("PRAGMA locking_mode = EXCLUSIVE")
                conn.execute("BEGIN EXCLUSIVE")
                conn.execute("COMMIT")
                print("held", flush=True)
                time.sleep(60)
                """
            ),
        ],
        stdout=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )

    try:
        assert holder.stdout is not None and holder.stdout.readline().strip() == "held"
        kms, cipher = _keys()
        client = SqliteClient(directory=tmp_path)

        with pytest.raises(CoreException) as refused:
            await _file(client).ready(cipher, kms)

        await client.close()

    finally:
        os.killpg(holder.pid, signal.SIGKILL)
        holder.wait(timeout=30)

    assert refused.value.code == "sqlite_store_busy"
    assert refused.value.kind is ExceptionKind.UNAVAILABLE


async def test_a_store_path_that_is_a_directory_is_a_store_failure(tmp_path: Path) -> None:
    (tmp_path / "state.db").mkdir(mode=0o700)
    kms, cipher = _keys()
    client = SqliteClient(directory=tmp_path)

    with pytest.raises(CoreException) as failed:
        await _file(client).ready(cipher, kms)

    await client.close()
    assert failed.value.code == "sqlite_store_failed"
    assert failed.value.kind is ExceptionKind.INFRASTRUCTURE


async def test_a_new_file_whose_creation_fails_is_left_to_create_again(tmp_path: Path) -> None:
    class _Broken(SealedFile):
        # The second statement fails, after the first ran inside the creating transaction.
        schema = ("CREATE TABLE things (k TEXT PRIMARY KEY)", "CREATE TABLE things (k TEXT)")

    kms, cipher = _keys()
    client = SqliteClient(directory=tmp_path)
    file = client.store("state", _Broken, lambda path: _Broken(client=client, path=path))

    for _ in range(2):
        # Rolled back each time, so the retry fails on the schema again, not on a transaction
        # the first attempt left open.
        with pytest.raises(CoreException) as failed:
            await file.ready(cipher, kms)

        assert "already exists" in str(failed.value), failed.value

    await client.close()

    with sqlite3.connect(tmp_path / "state.db") as conn:
        assert conn.execute("SELECT name FROM sqlite_master").fetchall() == []
        assert conn.execute("PRAGMA user_version").fetchone() == (0,)
    conn.close()


async def test_a_caller_error_after_sqlite_lost_the_transaction_is_the_one_raised(
    tmp_path: Path,
) -> None:
    client = SqliteClient(directory=tmp_path)
    file = _file(client)
    await file.ready(*_keys()[::-1])
    await file.run(
        lambda conn: conn.execute(
            f"PRAGMA max_page_count = {conn.execute('PRAGMA page_count').fetchone()[0] + 20}"
        )
    )

    # Nothing is left to roll back by the time the caller gives up: its own error surfaces.
    with pytest.raises(RuntimeError, match="the caller gives up"):
        async with file.transaction():
            with pytest.raises(CoreException):
                async with file.transaction():
                    await file.run(_put("big", "x" * 400_000))

            raise RuntimeError("the caller gives up")

    async with file.transaction():
        await file.run(_put("later"))

    assert [k for k, _ in await _rows(file)] == ["later"]
    await client.close()
