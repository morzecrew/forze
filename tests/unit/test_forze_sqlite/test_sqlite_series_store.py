"""The SQLite series store's own guarantees: file modes, safe names, the set-aside, wiring."""

from __future__ import annotations

import stat
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from forze.application.contracts.crypto import KeyRef, StaticKeyDirectory
from forze.application.contracts.series import SeriesSpec
from forze.application.execution import CryptoDepsModule, LifecyclePlan
from forze.application.execution.series import series_engine
from forze.base.exceptions import CoreException, ExceptionKind
from forze.testing import context_from_modules
from forze_kms.local import LockableKeyManagement
from forze_mock import MockDepsModule
from forze_sqlite import SqliteClient, SqliteDepsModule, SqliteSeriesFile, sqlite_lifecycle_step

# ----------------------- #

T0 = datetime(2026, 11, 1, tzinfo=UTC)
HOUR = timedelta(hours=1)


def _rows(client: SqliteClient, name: str) -> SqliteSeriesFile:
    return client.store(name, SqliteSeriesFile, lambda path: SqliteSeriesFile(client=client, path=path))


def _all(key: str) -> str:
    return key


async def test_files_are_created_private(tmp_path: Path) -> None:
    client = SqliteClient(directory=tmp_path / "history")
    spec = SeriesSpec(name="health", encryption="none")
    series = series_engine(context_from_modules(MockDepsModule()), spec, _rows(client, "health"))

    await series.append(T0, {"a": 1.0})

    assert stat.S_IMODE((tmp_path / "history").stat().st_mode) == 0o700
    assert stat.S_IMODE((tmp_path / "history" / "health.db").stat().st_mode) == 0o600
    await client.close()


@pytest.mark.parametrize("name", ["../escape", "a/b", ".hidden", "x" * 129, "", "sp ace"])
def test_a_name_that_is_not_a_safe_file_name_is_refused(tmp_path: Path, name: str) -> None:
    client = SqliteClient(directory=tmp_path)

    with pytest.raises(CoreException) as refused:
        _rows(client, name)

    assert refused.value.kind is ExceptionKind.CONFIGURATION

    with pytest.raises(CoreException):
        SqliteDepsModule(client=client, series=[name])


async def test_a_file_that_is_not_a_database_is_set_aside_and_kept(tmp_path: Path) -> None:
    garbage = b"not a database at all, " * 100
    (tmp_path / "health.db").write_bytes(garbage)
    client = SqliteClient(directory=tmp_path)
    spec = SeriesSpec(name="health", encryption="none")
    series = series_engine(context_from_modules(MockDepsModule()), spec, _rows(client, "health"))

    await series.append(T0, {"a": 2.0})

    (aside,) = tmp_path.glob("health.db.unreadable-*")
    assert aside.read_bytes() == garbage
    assert (await series.range(_all, T0, T0 + HOUR, HOUR))["a"][0].max == 2.0
    await client.close()


async def test_a_store_sealed_under_keys_that_are_gone_is_set_aside_unchanged(tmp_path: Path) -> None:
    def ctx(master: bytes) -> object:
        kms = LockableKeyManagement()
        kms.unlock({"k1": master})
        return context_from_modules(
            MockDepsModule(),
            CryptoDepsModule(kms=kms, directory=StaticKeyDirectory(KeyRef(key_id="k1"))),
        )

    spec = SeriesSpec(name="health")
    first = SqliteClient(directory=tmp_path)
    await series_engine(ctx(bytes(32)), spec, _rows(first, "health")).append(T0, {"a": 1.0})  # type: ignore[arg-type]
    await first.close()
    sealed = (tmp_path / "health.db").read_bytes()

    # A recreated key file: same key id, other key. The history is set aside, not lost.
    second = SqliteClient(directory=tmp_path)
    series = series_engine(ctx(bytes(range(32))), spec, _rows(second, "health"))  # type: ignore[arg-type]
    assert await series.range(_all, T0, T0 + HOUR, HOUR) == {}

    (aside,) = tmp_path.glob("health.db.unreadable-*")
    assert aside.read_bytes() == sealed
    await second.close()


async def test_the_deps_module_serves_its_routes_and_the_step_closes_the_client(
    tmp_path: Path,
) -> None:
    client = SqliteClient(directory=tmp_path)
    spec = SeriesSpec(name="health", encryption="none")
    ctx = context_from_modules(SqliteDepsModule(client=client, series=["health"]))

    await ctx.series.command(spec).append(T0, {"a": 3.0})
    out = await ctx.series.query(spec).range(_all, T0, T0 + HOUR, HOUR)
    report = await ctx.series.admin(spec).compact(T0 + HOUR)

    assert out["a"][0].max == 3.0
    assert report.rolled == {3600: 1}

    plan = LifecyclePlan.from_steps(sqlite_lifecycle_step()).freeze()
    await plan.startup(ctx)
    await plan.shutdown(ctx)

    with pytest.raises(CoreException) as closed:
        await ctx.series.query(spec).range(_all, T0, T0 + HOUR, HOUR)

    assert closed.value.kind is ExceptionKind.UNAVAILABLE


def test_a_sealing_spec_without_a_keyring_is_refused_when_its_port_is_built(
    tmp_path: Path,
) -> None:
    client = SqliteClient(directory=tmp_path)
    ctx = context_from_modules(SqliteDepsModule(client=client, series=["health"]))

    with pytest.raises(CoreException) as refused:
        ctx.series.query(SeriesSpec(name="health"))

    assert refused.value.code == "core.crypto.payload_cipher_missing"


async def test_a_quarantined_row_is_kept_until_its_tier_drops_it(tmp_path: Path) -> None:
    import sqlite3

    client = SqliteClient(directory=tmp_path)
    spec = SeriesSpec(name="health", encryption="none")
    rows = _rows(client, "health")
    series = series_engine(context_from_modules(MockDepsModule()), spec, rows)
    await series.append(T0, {"a": 1.0})
    await rows.insert(0, int((T0 + timedelta(minutes=1)).timestamp()), b"not zlib")

    report = await series.compact(T0 + HOUR)
    assert report.quarantined == {0: 1}

    def aside() -> list[tuple[int, int, str]]:
        with closing(sqlite3.connect(tmp_path / "health.db")) as conn:
            return conn.execute("SELECT tier, at, code FROM series_quarantine").fetchall()

    assert aside() == [(0, int(T0.timestamp()) + 60, "core.series.row_unreadable")]

    await series.compact(T0 + timedelta(days=8))  # past raw_keep, and the hour is rolled up
    assert aside() == []
    await client.close()


async def test_a_symlinked_store_file_is_refused(tmp_path: Path) -> None:
    (tmp_path / "elsewhere.db").write_bytes(b"")
    (tmp_path / "health.db").symlink_to(tmp_path / "elsewhere.db")
    client = SqliteClient(directory=tmp_path)
    spec = SeriesSpec(name="health", encryption="none")
    series = series_engine(context_from_modules(MockDepsModule()), spec, _rows(client, "health"))

    with pytest.raises(CoreException) as refused:
        await series.append(T0, {"a": 1.0})

    assert refused.value.kind is ExceptionKind.INFRASTRUCTURE
    assert (tmp_path / "elsewhere.db").read_bytes() == b""
    await client.close()


async def test_every_set_aside_keeps_its_file_and_journal(tmp_path: Path) -> None:
    client = SqliteClient(directory=tmp_path)
    rows = _rows(client, "health")

    for round_ in range(2):
        (tmp_path / "health.db").write_bytes(b"garbage %d" % round_)
        (tmp_path / "health.db-journal").write_bytes(b"journal %d" % round_)
        await rows.set_aside("test")

    kept = sorted(p.read_bytes() for p in tmp_path.glob("health.db.unreadable-*") if not p.name.endswith("-journal"))
    journals = sorted(p.read_bytes() for p in tmp_path.glob("health.db.unreadable-*-journal"))
    assert kept == [b"garbage 0", b"garbage 1"]
    assert journals == [b"journal 0", b"journal 1"]
    await client.close()


async def test_a_filesystem_failure_is_an_infrastructure_error(tmp_path: Path) -> None:
    (tmp_path / "blocked").write_text("a file where the directory should be")
    client = SqliteClient(directory=tmp_path / "blocked")
    spec = SeriesSpec(name="health", encryption="none")
    series = series_engine(context_from_modules(MockDepsModule()), spec, _rows(client, "health"))

    with pytest.raises(CoreException) as refused:
        await series.append(T0, {"a": 1.0})

    assert refused.value.kind is ExceptionKind.INFRASTRUCTURE
    await client.close()


def test_names_that_differ_only_in_case_are_refused(tmp_path: Path) -> None:
    client = SqliteClient(directory=tmp_path)
    _rows(client, "Health")

    with pytest.raises(CoreException):
        _rows(client, "health")

    with pytest.raises(CoreException):
        SqliteDepsModule(client=client, series=["Health", "health"])


def test_a_single_string_is_one_series_name(tmp_path: Path) -> None:
    module = SqliteDepsModule(client=SqliteClient(directory=tmp_path), series="health")

    assert module.series == frozenset({"health"})


async def test_worker_calls_run_on_the_callers_clock(tmp_path: Path) -> None:
    import sqlite3

    from forze.base.primitives import FrozenTimeSource, bind_time_source

    client = SqliteClient(directory=tmp_path)
    rows = _rows(client, "clock")
    await rows.insert(0, 1, b"blob")

    with bind_time_source(FrozenTimeSource(T0)):
        await rows.quarantine(0, 1, "core.series.row_unreadable")

    with closing(sqlite3.connect(tmp_path / "clock.db")) as conn:
        (moved_at,) = conn.execute("SELECT moved_at FROM series_quarantine").fetchone()

    assert moved_at == int(T0.timestamp())
    await client.close()


async def test_concurrent_closes_share_one_teardown(tmp_path: Path) -> None:
    import asyncio

    client = SqliteClient(directory=tmp_path)
    await _rows(client, "health").get(0, 0)

    await asyncio.gather(client.close(), client.close())

    with pytest.raises(CoreException):
        await _rows(client, "health").get(0, 0)


async def test_a_store_path_that_is_not_a_regular_file_is_refused(tmp_path: Path) -> None:
    import os

    os.mkfifo(tmp_path / "pipe.db")
    client = SqliteClient(directory=tmp_path)

    with pytest.raises(CoreException) as refused:
        await _rows(client, "pipe").verify()

    assert refused.value.code == "sqlite_store_not_a_file"
    await client.close()


async def test_a_row_call_on_an_unreachable_directory_is_an_infrastructure_error(
    tmp_path: Path,
) -> None:
    (tmp_path / "blocked").write_text("a file where the directory should be")
    client = SqliteClient(directory=tmp_path / "blocked")

    with pytest.raises(CoreException) as refused:
        await _rows(client, "health").get(0, 0)

    assert refused.value.kind is ExceptionKind.INFRASTRUCTURE
    await client.close()


async def test_a_store_that_cannot_be_set_aside_is_unavailable(tmp_path: Path) -> None:
    import stat as st

    client = SqliteClient(directory=tmp_path / "history")
    rows = _rows(client, "health")
    await rows.get(0, 0)  # the file exists
    (tmp_path / "history").chmod(st.S_IRUSR | st.S_IXUSR)  # no rename inside it

    try:
        with pytest.raises(CoreException) as refused:
            await rows.set_aside("test")

        assert refused.value.code == "core.series.store_unavailable"

    finally:
        (tmp_path / "history").chmod(st.S_IRWXU)
        await client.close()


async def test_setting_aside_a_store_with_no_file_yet_starts_one(tmp_path: Path) -> None:
    client = SqliteClient(directory=tmp_path)
    rows = _rows(client, "fresh")

    await rows.set_aside("test")

    assert (tmp_path / "fresh.db").exists()
    assert list(tmp_path.glob("fresh.db.unreadable-*")) == []
    await client.close()


async def test_a_directory_another_user_can_write_is_refused(tmp_path: Path) -> None:
    shared = tmp_path / "shared"
    shared.mkdir()
    shared.chmod(0o777)
    client = SqliteClient(directory=shared)

    with pytest.raises(CoreException) as refused:
        await _rows(client, "health").verify()

    assert refused.value.code == "sqlite_directory_not_private"
    await client.close()


async def test_a_store_file_swapped_while_it_opens_is_refused(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import os
    import sqlite3

    from forze_sqlite.adapters import series as adapter

    real_connect = sqlite3.connect

    def swapping_connect(path: object, **kwargs: object) -> sqlite3.Connection:
        os.replace(tmp_path / "health.db", tmp_path / "moved.db")
        (tmp_path / "health.db").write_bytes(b"")  # another file now holds the name

        return real_connect(path, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(adapter.sqlite3, "connect", swapping_connect)
    client = SqliteClient(directory=tmp_path)

    with pytest.raises(CoreException) as refused:
        await _rows(client, "health").verify()

    assert refused.value.code == "sqlite_store_swapped"
    await client.close()


async def test_a_failed_check_after_connecting_closes_the_connection(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import os
    import sqlite3

    from forze_sqlite.kernel import files as adapter

    closed: list[bool] = []

    class Tracked(sqlite3.Connection):
        def close(self) -> None:
            closed.append(True)
            super().close()

    real_connect, real_lstat = sqlite3.connect, os.lstat
    store = tmp_path / "health.db"

    def failing_lstat(path: object, *args: object, **kwargs: object) -> os.stat_result:
        # Only the check after connecting: the one before any descriptor must pass.
        if connected and Path(path) == store:  # type: ignore[arg-type]
            raise OSError("the disk went away")

        return real_lstat(path, *args, **kwargs)  # type: ignore[arg-type]

    connected: list[bool] = []

    def tracked_connect(path: object, **kw: object) -> sqlite3.Connection:
        connected.append(True)
        return real_connect(path, factory=Tracked, **kw)  # type: ignore[arg-type,call-overload]

    monkeypatch.setattr(adapter.sqlite3, "connect", tracked_connect)
    monkeypatch.setattr(adapter.os, "lstat", failing_lstat)
    client = SqliteClient(directory=tmp_path)

    with pytest.raises(CoreException) as failed:
        await _rows(client, "health").verify()

    assert failed.value.kind is ExceptionKind.INFRASTRUCTURE
    assert closed == [True]
    await client.close()


async def test_a_journal_that_cannot_move_brings_the_file_back(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = SqliteClient(directory=tmp_path)
    rows = _rows(client, "health")
    (tmp_path / "health.db").write_bytes(b"garbage")
    (tmp_path / "health.db-journal").write_bytes(b"journal")
    real_rename = Path.rename

    def rename(self: Path, target: Path) -> Path:
        if self.name.endswith("-journal"):
            raise OSError("cannot move the journal")

        return real_rename(self, target)

    monkeypatch.setattr(Path, "rename", rename)

    with pytest.raises(CoreException) as refused:
        await rows.set_aside("test")

    assert refused.value.code == "core.series.store_unavailable"
    assert (tmp_path / "health.db").read_bytes() == b"garbage", "the pair stays together for a retry"
    assert list(tmp_path.glob("health.db.unreadable-*")) == []
    await client.close()


async def test_a_cell_that_is_not_a_blob_is_an_unreadable_row(tmp_path: Path) -> None:
    import sqlite3

    client = SqliteClient(directory=tmp_path)
    spec = SeriesSpec(name="health", encryption="none")
    series = series_engine(context_from_modules(MockDepsModule()), spec, _rows(client, "health"))
    await series.append(T0, {"a": 1.0})

    with closing(sqlite3.connect(tmp_path / "health.db", isolation_level=None)) as conn:
        conn.execute("INSERT INTO series_rows VALUES (0, ?, 'text, not a blob')", (int(T0.timestamp()) + 60,))

    with pytest.raises(CoreException) as refused:
        await series.range(_all, T0, T0 + HOUR, HOUR)

    assert refused.value.code == "core.series.row_unreadable"
    await client.close()


async def test_a_store_on_disk_under_another_case_is_refused(tmp_path: Path) -> None:
    (tmp_path / "Health.db").write_bytes(b"")  # made by an earlier run, under another spelling
    client = SqliteClient(directory=tmp_path)

    with pytest.raises(CoreException) as refused:
        await _rows(client, "health").verify()

    assert refused.value.code == "sqlite_store_name_case_clash"
    await client.close()


async def test_a_closed_client_builds_no_store(tmp_path: Path) -> None:
    client = SqliteClient(directory=tmp_path)
    await client.close()
    built: list[Path] = []

    with pytest.raises(CoreException) as refused:
        client.store("late", SqliteSeriesFile, lambda path: built.append(path))  # type: ignore[arg-type,func-returntype]

    assert refused.value.code == "sqlite_client_closed"
    assert built == []


def test_a_store_kept_as_another_kind_is_refused(tmp_path: Path) -> None:
    class Other:
        def close_sync(self) -> None:
            pass

    client = SqliteClient(directory=tmp_path)
    client.store("health", Other, lambda path: Other())

    with pytest.raises(CoreException) as refused:
        _rows(client, "health")

    assert refused.value.code == "sqlite_store_kind_clash"


async def test_close_reaches_every_store_when_one_fails(tmp_path: Path) -> None:
    closed: list[str] = []

    class Store:
        def __init__(self, name: str) -> None:
            self.name = name

        def close_sync(self) -> None:
            closed.append(self.name)

            if self.name == "first":
                raise RuntimeError("first store failed to close")

    client = SqliteClient(directory=tmp_path)
    client.store("first", Store, lambda path: Store("first"))
    client.store("second", Store, lambda path: Store("second"))

    with pytest.raises(RuntimeError, match="first store"):
        await client.close()

    assert closed == ["first", "second"]


async def test_close_raises_every_failure_together(tmp_path: Path) -> None:
    class Failing:
        def __init__(self, name: str) -> None:
            self.name = name

        def close_sync(self) -> None:
            raise RuntimeError(f"{self.name} failed to close")

    client = SqliteClient(directory=tmp_path)
    client.store("first", Failing, lambda path: Failing("first"))
    client.store("second", Failing, lambda path: Failing("second"))

    with pytest.raises(ExceptionGroup) as failed:
        await client.close()

    assert sorted(str(e) for e in failed.value.exceptions) == ["first failed to close", "second failed to close"]


@pytest.mark.parametrize("mode", [0o644, 0o700], ids=["readable", "executable"])
async def test_an_existing_store_file_with_another_mode_is_narrowed(tmp_path: Path, mode: int) -> None:
    (tmp_path / "health.db").write_bytes(b"")
    (tmp_path / "health.db").chmod(mode)
    client = SqliteClient(directory=tmp_path)

    await _rows(client, "health").verify()

    assert stat.S_IMODE((tmp_path / "health.db").stat().st_mode) == 0o600
    await client.close()


async def test_reencrypt_moving_the_canary_aside_makes_the_next_call_probe(tmp_path: Path) -> None:
    import zlib

    client = SqliteClient(directory=tmp_path)
    rows = _rows(client, "canary")
    spec = SeriesSpec(name="canary", encryption="none")
    series = series_engine(context_from_modules(MockDepsModule()), spec, rows)
    await series.append(T0, {"a": 1.0})
    await rows.replace(-1, 0, zlib.compress(b"not a canary"))

    report = await series.reencrypt()

    assert report.quarantined == 1
    assert rows.state.probed is None, "the next call finds rows without a canary and sets them aside"
    await client.close()
