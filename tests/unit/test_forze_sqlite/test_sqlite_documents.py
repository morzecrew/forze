"""The SQLite documents file: sealed rows, revisions, unique indexes, transactions, refusals."""

from __future__ import annotations

import asyncio
import os
import sqlite3
import stat
from datetime import UTC, datetime
from enum import Enum
from ipaddress import IPv4Address
from pathlib import Path
from uuid import uuid4
from zoneinfo import ZoneInfo

import pytest
from pydantic import BaseModel, field_validator

from forze.application.contracts.crypto import FieldEncryption
from forze.application.contracts.crypto.deps import KeyringDepKey
from forze.application.contracts.document import (
    DocumentIndex,
    KeyedUpdate,
    DocumentSpec,
    DocumentWriteTypes,
)
from forze.application.contracts.deps import backend_of
from forze.application.contracts.guarantees import UniqueTogether
from forze.application.contracts.querying import QueryExpr
from forze.application.contracts.querying.pagination.cursor_token import (
    CursorTokenSigner,
    bind_cursor_signer,
)
from forze.application.contracts.querying.internal import QueryAnd, QueryField, QueryOr
from forze.application.contracts.transaction import IsolationLevel, ReadOnlyAware, TxCapabilities
from forze.base.exceptions import CoreException, ExceptionKind, exc
from forze.domain.models import BaseDTO, CreateDocumentCmd, Document, ReadDocument
from forze.testing import context_from_modules
from forze_sqlite import SqliteClient, SqliteDepsModule, SqliteTxManager
from forze_sqlite.adapters.documents import fetch_id
from forze_sqlite.execution.deps.module import documents_file
from tests.support.sqlite_store import OTHER_MASTER, TX, SqliteStoreHarness, sqlite_store

# ----------------------- #


class _Fields(BaseModel):
    login: str
    note: str | None = None
    secret: str = "s3cr3t-value"


class ThingCreate(CreateDocumentCmd, _Fields):
    pass


class Thing(Document, _Fields):
    pass


class ThingRead(ReadDocument, _Fields):
    pass


class ThingUpdate(BaseDTO):
    login: str | None = None
    note: str | None = None


def _spec(name: str = "things", **kwargs: object) -> DocumentSpec[ThingRead, Thing, ThingCreate, ThingUpdate]:
    return DocumentSpec(
        name=name,
        read=ThingRead,
        write=DocumentWriteTypes(domain=Thing, create_cmd=ThingCreate, update_cmd=ThingUpdate),
        **kwargs,  # type: ignore[arg-type]
    )


UNIQUE = _spec(required_indexes=(DocumentIndex(fields=("login",), unique=True),))
SKIP_NULL = _spec(
    "notes", required_indexes=(DocumentIndex(fields=("note",), unique=True, skip_null=True),)
)


class LoweringThing(Document, _Fields):
    """Reads a login in lower case, as a codec that normalizes on read does."""

    @field_validator("login")
    @classmethod
    def _lower(cls, value: str) -> str:
        return value.lower()


LOWERING = DocumentSpec(
    name="things",
    read=ThingRead,
    write=DocumentWriteTypes(domain=LoweringThing, create_cmd=ThingCreate, update_cmd=ThingUpdate),
    required_indexes=UNIQUE.required_indexes,
)


class Shade(Enum):
    RED = "red"
    BLUE = "blue"


class _Shaded(BaseModel):
    shade: Shade
    address: IPv4Address


class ShadedCreate(CreateDocumentCmd, _Shaded):
    pass


class Shaded(Document, _Shaded):
    pass


class ShadedRead(ReadDocument, _Shaded):
    pass


@pytest.fixture
async def store(tmp_path: Path) -> SqliteStoreHarness:
    harness = sqlite_store(tmp_path, documents=["things", "notes", "other"])
    yield harness  # type: ignore[misc]
    await harness.close()


# ....................... #


def test_the_fetch_plan_reads_one_ref_only_for_a_top_level_id_equality() -> None:
    record = uuid4()

    def field(name: str, op: str, value: object) -> QueryField:
        return QueryField(name=name, op=op, value=value)  # type: ignore[arg-type]

    plans: list[tuple[QueryExpr | None, object]] = [
        (None, None),
        (field("id", "$eq", record), record),
        (field("id", "$eq", str(record)), record),
        (QueryAnd(items=(field("login", "$eq", "a"), field("id", "$eq", record))), record),
        (field("id", "$eq", "not-a-uuid"), None),
        (field("id", "$in", [record]), None),
        (field("login", "$eq", "a"), None),
        (QueryOr(items=(field("id", "$eq", record), field("login", "$eq", "a"))), None),
    ]

    for expr, expected in plans:
        assert fetch_id(expr) == expected, expr


async def test_rows_round_trip_and_the_whole_filter_decides(store: SqliteStoreHarness) -> None:
    command, query = store.ctx.document.command(_spec()), store.ctx.document.query(_spec())
    a = await command.create(ThingCreate(login="a", note="x"))
    await command.create(ThingCreate(login="b"))

    assert (await query.get(a.id)).login == "a"
    assert await query.find({"$values": {"id": a.id, "login": "b"}}) is None
    assert (await query.find({"$values": {"id": a.id, "login": "a"}})).id == a.id  # type: ignore[union-attr]
    page = await query.find_many(sorts={"login": "desc"})
    assert [row.login for row in page.hits] == ["b", "a"]
    assert await query.count({"$values": {"note": None}}) == 1


async def test_specs_share_the_file_but_not_their_rows(store: SqliteStoreHarness) -> None:
    things = store.ctx.document.command(_spec())
    other = store.ctx.document.query(_spec("other"))
    created = await things.create(ThingCreate(login="a"))

    assert await other.count() == 0

    with pytest.raises(CoreException) as missing:
        await other.get(created.id)

    assert missing.value.kind is ExceptionKind.NOT_FOUND


async def test_a_stale_revision_is_refused_with_no_driver_error_behind_it(store: SqliteStoreHarness) -> None:
    command = store.ctx.document.command(_spec())
    created = await command.create(ThingCreate(login="a"))
    await command.update(created.id, created.rev, ThingUpdate(note="1"))

    with pytest.raises(CoreException) as stale:
        await command.update(created.id, created.rev, ThingUpdate(note="2"))

    assert stale.value.code == "revision_mismatch"
    assert stale.value.kind is ExceptionKind.PRECONDITION
    cause: BaseException | None = stale.value

    while cause is not None:
        assert not isinstance(cause, sqlite3.Error)
        cause = cause.__cause__ or cause.__context__

    assert (await store.ctx.document.query(_spec()).get(created.id)).note == "1"


async def test_a_touch_or_an_update_leaves_the_fields_it_does_not_change_as_stored(
    store: SqliteStoreHarness,
) -> None:
    plain = store.ctx.document.command(UNIQUE)
    row = await plain.create(ThingCreate(login="A", note="kept"))
    await plain.create(ThingCreate(login="a"))
    lowering = store.ctx.document.command(LOWERING)

    # Writing back the login as read would give this row "a", which the other row holds.
    await lowering.touch(row.id)
    stored = await store.ctx.document.query(UNIQUE).get(row.id)
    assert (stored.login, stored.note, stored.rev) == ("A", "kept", row.rev + 1)

    await lowering.update(row.id, stored.rev, ThingUpdate(note="changed"))
    stored = await store.ctx.document.query(UNIQUE).get(row.id)
    assert (stored.login, stored.note, stored.rev) == ("A", "changed", row.rev + 2)


async def test_a_batch_with_one_stale_row_writes_nothing(store: SqliteStoreHarness) -> None:
    command, query = store.ctx.document.command(_spec()), store.ctx.document.query(_spec())
    a = await command.create(ThingCreate(login="a"))
    b = await command.create(ThingCreate(login="b"))
    await command.touch(b.id)

    with pytest.raises(CoreException) as stale:
        await command.update_many(
            [KeyedUpdate(a.id, a.rev, ThingUpdate(note="n")), KeyedUpdate(b.id, b.rev, ThingUpdate(note="n"))]
        )

    assert stale.value.code == "revision_mismatch"
    assert (await query.get(a.id)).note is None

    with pytest.raises(CoreException):
        await command.kill_many([a.id, uuid4()])

    assert await query.count() == 2


async def test_a_unique_index_refuses_a_second_holder_and_skips_nulls_when_asked(
    store: SqliteStoreHarness,
) -> None:
    command = store.ctx.document.command(UNIQUE)
    a = await command.create(ThingCreate(login="a"))

    with pytest.raises(CoreException) as duplicate:
        await command.create(ThingCreate(login="a"))

    assert duplicate.value.kind is ExceptionKind.CONFLICT

    b = await command.create(ThingCreate(login="b"))

    with pytest.raises(CoreException) as renamed:
        await command.update(b.id, b.rev, ThingUpdate(login="a"))

    assert renamed.value.kind is ExceptionKind.CONFLICT
    await command.update(a.id, a.rev, ThingUpdate(note="unrelated field"))

    with pytest.raises(CoreException) as within:
        await command.create_many([ThingCreate(login="c"), ThingCreate(login="c")])

    assert within.value.kind is ExceptionKind.CONFLICT
    assert await store.ctx.document.query(UNIQUE).count() == 2

    notes = store.ctx.document.command(SKIP_NULL)
    await notes.create_many([ThingCreate(login="x"), ThingCreate(login="y")])
    await notes.create(ThingCreate(login="z", note="n"))

    with pytest.raises(CoreException):
        await notes.create(ThingCreate(login="w", note="n"))


@pytest.mark.parametrize("field", ["shade", "address"])
async def test_a_value_stored_in_another_form_still_holds_its_unique_value(
    store: SqliteStoreHarness, field: str
) -> None:
    spec = DocumentSpec(
        name="things",
        read=ShadedRead,
        write=DocumentWriteTypes(domain=Shaded, create_cmd=ShadedCreate),
        required_indexes=(DocumentIndex(fields=(field,), unique=True),),
    )
    command = store.ctx.document.command(spec)
    # Written as an enum member and an address object, stored as "red" and "10.0.0.1".
    await command.create(ShadedCreate(shade=Shade.RED, address=IPv4Address("10.0.0.1")))

    with pytest.raises(CoreException) as duplicate:
        await command.create(ShadedCreate(shade=Shade.RED, address=IPv4Address("10.0.0.1")))

    assert duplicate.value.kind is ExceptionKind.CONFLICT
    await command.create(ShadedCreate(shade=Shade.BLUE, address=IPv4Address("10.0.0.2")))
    assert await store.ctx.document.query(spec).count() == 2


def test_equal_mappings_in_another_key_order_hold_one_unique_value() -> None:
    from forze_sqlite.adapters.documents import _index_key  # pyright: ignore[reportPrivateUsage]

    index = DocumentIndex(fields=("meta",), unique=True)
    first = _index_key({"meta": {"a": 1, "b": [{"x": 1, "y": 2}]}}, index)
    second = _index_key({"meta": {"b": [{"y": 2, "x": 1}], "a": 1}}, index)

    assert first == second


def test_equal_unhashable_values_in_another_order_hold_one_unique_value() -> None:
    from forze_sqlite.adapters.documents import _index_key  # pyright: ignore[reportPrivateUsage]

    index = DocumentIndex(fields=("meta",), unique=True)
    # 1 and 9 share a slot in a small set, so each set lists them in the order they were added.
    pairs = [
        ({1: "a", 2: "b", "c": [3]}, {"c": [3], 2: "b", 1: "a"}),
        ({"tags": {1, 9}}, {"tags": {9, 1}}),
        ([frozenset({1, 9})], [frozenset({9, 1})]),
    ]

    for first, second in pairs:
        assert _index_key({"meta": first}, index) == _index_key({"meta": second}, index), first


def test_a_mapping_holding_the_tag_key_keeps_its_own_unique_value() -> None:
    from forze_sqlite.adapters.documents import _index_key  # pyright: ignore[reportPrivateUsage]

    index = DocumentIndex(fields=("meta",), unique=True)

    def key(meta: object) -> object:
        return _index_key({"meta": meta}, index)

    # Plain data under "$", the key the encoder tags values with: a list, not a set.
    assert key({"$": ["s", [2, 1]]}) != key({"$": ["s", [1, 2]]})

    for literal in (5, None, [], {"x": 1}):
        assert key({"$": literal}) == key({"$": literal}), literal

    assert key({"$": {1, 9}}) == key({"$": {9, 1}}), "a real set in it is still ordered"


def test_an_unhashable_value_never_takes_the_unique_value_of_a_stored_one() -> None:
    from forze_sqlite.adapters.documents import _index_key  # pyright: ignore[reportPrivateUsage]

    index = DocumentIndex(fields=("key",), unique=True)

    # Each bytes value is what serializing the list next to it once wrote.
    assert _index_key({"key": [1]}, index) != _index_key({"key": b'{"k":[[1]]}'}, index)
    assert _index_key({"key": {"a": 1}}, index) != _index_key({"key": b'{"v":{"a":1}}'}, index)


def test_a_unique_index_over_an_instant_and_an_unhashable_value_keys_both() -> None:
    from forze_sqlite.adapters.documents import _index_key  # pyright: ignore[reportPrivateUsage]

    index = DocumentIndex(fields=("at", "tags"), unique=True)
    # 02:30 came twice that night: Python calls the two equal, and they are an hour apart.
    first = datetime(2025, 10, 26, 2, 30, tzinfo=ZoneInfo("Europe/Berlin"))
    second, same = first.replace(fold=1), first.astimezone(UTC)

    def key(at: datetime, tags: list[int]) -> object:
        return _index_key({"at": at, "tags": tags}, index)

    assert key(first, [1]) != key(second, [1])
    assert key(first, [1]) == key(same, [1])
    assert key(first, [1]) != key(first, [2])


async def test_concurrent_creates_of_one_unique_value_leave_one_row(store: SqliteStoreHarness) -> None:
    command = store.ctx.document.command(UNIQUE)
    results = await asyncio.gather(
        *(command.create(ThingCreate(login="same")) for _ in range(5)), return_exceptions=True
    )

    refused = [r for r in results if isinstance(r, CoreException)]
    assert len(refused) == 4
    assert all(r.kind is ExceptionKind.CONFLICT for r in refused)
    assert await store.ctx.document.query(UNIQUE).count() == 1


@pytest.mark.parametrize("stale_first", [True, False], ids=["stale_first", "batch_first"])
async def test_concurrent_writes_in_one_transaction_leave_nothing_when_it_fails(
    tmp_path: Path, stale_first: bool
) -> None:
    store = sqlite_store(tmp_path, documents=["things"])
    command, query = store.ctx.document.command(_spec()), store.ctx.document.query(_spec())
    a = await command.create(ThingCreate(login="a"))
    await command.update(a.id, a.rev, ThingUpdate(note="moved on"))
    others = [await command.create(ThingCreate(login=f"o{i}")) for i in range(20)]
    tasks: list[asyncio.Task[object]] = []

    def stale() -> asyncio.Task[object]:
        return asyncio.create_task(command.update(a.id, a.rev, ThingUpdate(note="doomed")))

    def batch() -> asyncio.Task[object]:
        updates = [KeyedUpdate(o.id, o.rev, ThingUpdate(note="doomed")) for o in others]
        return asyncio.create_task(command.update_many(updates))

    with pytest.raises(CoreException):
        async with store.ctx.tx_ctx.scope(TX):
            tasks.extend([stale(), batch()] if stale_first else [batch(), stale()])
            await asyncio.gather(*tasks)

    # The sibling gather left running finishes, or is refused, before anything is checked.
    await asyncio.wait(tasks)
    codes = {getattr(task.exception(), "code", None) for task in tasks}
    # The batch overlaps the stale update and is refused, or outlives the rollback and is.
    assert codes <= {
        "revision_mismatch",
        "sqlite_transaction_concurrent_write",
        "sqlite_transaction_ended",
    }, codes
    assert len(codes) == 2, codes
    assert not [row.login for row in (await query.find_many()).hits if row.note == "doomed"]
    await store.close()

    again = sqlite_store(tmp_path, documents=["things"])
    rows = (await again.ctx.document.query(_spec()).find_many()).hits
    assert not [row.login for row in rows if row.note == "doomed"], "nothing reached the file"
    await again.close()


async def test_a_call_caught_midway_by_the_end_of_its_transaction_is_refused(
    store: SqliteStoreHarness,
) -> None:
    command = store.ctx.document.command(_spec())
    others = [await command.create(ThingCreate(login=f"o{i}")) for i in range(5)]
    child: list[asyncio.Task[object]] = []
    seen: list[str] = []
    file = documents_file(store.client, "state")
    await file.run(lambda conn: conn.set_trace_callback(seen.append))

    async with store.ctx.tx_ctx.scope(TX):
        updates = [KeyedUpdate(o.id, o.rev, ThingUpdate(note="late")) for o in others]
        child.append(asyncio.create_task(command.update_many(updates)))

        # Leave while the child is midway: it has opened its savepoint, nothing more.
        for _ in range(1000):
            if any(sql.startswith("SAVEPOINT") for sql in seen):
                break

            await asyncio.sleep(0.001)

    with pytest.raises(CoreException) as refused:
        await child[0]

    assert refused.value.code == "sqlite_transaction_ended"
    rows = (await store.ctx.document.query(_spec()).find_many()).hits
    assert not [row.login for row in rows if row.note == "late"]


async def test_a_transaction_spans_specs_and_rolls_back_together(store: SqliteStoreHarness) -> None:
    things = store.ctx.document.command(_spec())
    other = store.ctx.document.command(_spec("other"))

    with pytest.raises(RuntimeError):
        async with store.ctx.tx_ctx.scope(TX):
            await things.create(ThingCreate(login="a"))
            await other.create(ThingCreate(login="b"))
            raise RuntimeError

    assert await store.ctx.document.query(_spec()).count() == 0
    assert await store.ctx.document.query(_spec("other")).count() == 0

    async with store.ctx.tx_ctx.scope(TX):
        await things.create(ThingCreate(login="a"))
        await other.create(ThingCreate(login="b"))

    assert await store.ctx.document.query(_spec("other")).count() == 1


async def test_the_manager_and_ports_report_enlistment_and_capabilities(store: SqliteStoreHarness) -> None:
    query = store.ctx.document.query(_spec())
    adapter = backend_of(query)
    assert adapter.is_transactionally_enlisted() is False  # type: ignore[attr-defined]

    async with store.ctx.tx_ctx.scope(TX):
        assert adapter.is_transactionally_enlisted() is True  # type: ignore[attr-defined]

    tx = SqliteTxManager(file=adapter.read_gw.client, cipher=adapter.read_gw.cipher)  # type: ignore[attr-defined]
    assert tx.capabilities() == TxCapabilities(isolation=frozenset(IsolationLevel), savepoints=True)
    assert tx.is_transactionally_enlisted() is False

    async with store.ctx.tx_ctx.scope(TX):
        assert tx.is_transactionally_enlisted() is True

    # Every route is deployment-wide: no port asks for a tenant.
    assert query.tenant_aware is False
    assert store.ctx.document.command(_spec()).tenant_aware is False


async def test_the_manager_reports_only_a_read_only_root_as_enforced(store: SqliteStoreHarness) -> None:
    # A read-only root runs under query_only, so its commit writes nothing: a cancellation there
    # stays retryable. A nested scope takes its root's answer.
    adapter = backend_of(store.ctx.document.query(_spec()))
    tx = SqliteTxManager(file=adapter.read_gw.client, cipher=adapter.read_gw.cipher)  # type: ignore[attr-defined]
    assert isinstance(tx, ReadOnlyAware)
    assert tx.read_only_enforced() is False

    async with store.ctx.tx_ctx.scope(TX, read_only=True):
        assert tx.read_only_enforced() is True

        async with store.ctx.tx_ctx.scope(TX, read_only=True):
            assert tx.read_only_enforced() is True

    async with store.ctx.tx_ctx.scope(TX):
        assert tx.read_only_enforced() is False

        async with store.ctx.tx_ctx.scope(TX):
            assert tx.read_only_enforced() is False

    assert tx.read_only_enforced() is False


async def test_no_identifier_or_value_of_a_stored_row_is_in_the_file(
    store: SqliteStoreHarness, tmp_path: Path
) -> None:
    command = store.ctx.document.command(_spec())
    created = await command.create(ThingCreate(login="visible-login", note="visible-note"))
    await command.update(created.id, created.rev, ThingUpdate(note="another-visible-note"))
    await store.close()

    raw = b"".join(path.read_bytes() for path in tmp_path.iterdir())

    for needle in (b"visible-login", b"visible-note", b"s3cr3t-value", created.id.bytes):
        assert needle not in raw
    assert str(created.id).encode() not in raw
    assert created.id.hex.encode() not in raw
    assert stat.S_IMODE((tmp_path / "state.db").stat().st_mode) == 0o600


async def test_a_blob_moved_to_another_row_spec_or_file_does_not_open(tmp_path: Path) -> None:
    first = sqlite_store(tmp_path / "one", documents=["things", "other"])
    command = first.ctx.document.command(_spec())
    a = await command.create(ThingCreate(login="a"))
    b = await command.create(ThingCreate(login="b"))
    await first.ctx.document.command(_spec("other")).create(ThingCreate(login="o"))
    await first.close()

    path = tmp_path / "one" / "state.db"

    def swap(sql: str) -> None:
        with sqlite3.connect(path) as conn:
            conn.execute(sql)
        conn.close()

    # a's blob under b's ref
    swap(
        "UPDATE documents SET blob = (SELECT blob FROM documents d WHERE d.spec = 'things' "
        "ORDER BY d.ref LIMIT 1) WHERE spec = 'things' AND ref = (SELECT max(ref) FROM documents "
        "WHERE spec = 'things')"
    )
    again = sqlite_store(tmp_path / "one", documents=["things", "other"])

    with pytest.raises(CoreException) as moved:
        await again.ctx.document.query(_spec()).count()

    assert moved.value.code == "sqlite_row_unreadable"
    assert moved.value.kind is ExceptionKind.INTERNAL
    await again.close()

    # a row of 'other' renamed into 'things'
    second = sqlite_store(tmp_path / "two", documents=["things", "other"])
    await second.ctx.document.command(_spec("other")).create(ThingCreate(login="o"))
    await second.close()
    swap_path = tmp_path / "two" / "state.db"

    with sqlite3.connect(swap_path) as conn:
        conn.execute("UPDATE documents SET spec = 'things'")
    conn.close()
    reopened = sqlite_store(tmp_path / "two", documents=["things"])

    with pytest.raises(CoreException) as renamed:
        await reopened.ctx.document.query(_spec()).count()

    assert renamed.value.code == "sqlite_row_unreadable"
    await reopened.close()

    # a row copied into another store's file (another token key)
    third = sqlite_store(tmp_path / "three", documents=["things"])
    await third.ctx.document.command(_spec()).create(ThingCreate(login="t"))
    await third.close()

    with sqlite3.connect(tmp_path / "three" / "state.db") as conn:
        conn.execute(f"ATTACH DATABASE '{path}' AS one")
        conn.execute("DELETE FROM documents")
        conn.execute("INSERT INTO documents SELECT * FROM one.documents WHERE spec = 'things'")
    conn.close()
    fourth = sqlite_store(tmp_path / "three", documents=["things"])

    with pytest.raises(CoreException) as copied:
        await fourth.ctx.document.query(_spec()).count()

    assert copied.value.code == "sqlite_row_unreadable"
    await fourth.close()
    _ = a, b


async def test_locked_keys_refuse_every_call_on_an_empty_store_too(tmp_path: Path) -> None:
    harness = sqlite_store(tmp_path, documents=["things"], master=None)
    command, query = harness.ctx.document.command(_spec()), harness.ctx.document.query(_spec())

    calls = [
        lambda: query.count(),
        lambda: query.get(uuid4()),
        lambda: command.create(ThingCreate(login="a")),
    ]

    for call in calls:
        with pytest.raises(CoreException) as locked:
            await call()

        assert locked.value.code == "core.crypto.locked"

    with pytest.raises(CoreException) as scope:
        async with harness.ctx.tx_ctx.scope(TX):
            pass

    assert scope.value.code == "core.crypto.locked"

    from tests.support.sqlite_store import MASTER

    harness.kms.unlock(dict(MASTER))
    created = await command.create(ThingCreate(login="a"))
    harness.kms.lock()

    with pytest.raises(CoreException) as relocked:
        await query.get(created.id)

    assert relocked.value.code == "core.crypto.locked"
    harness.kms.unlock(dict(MASTER))
    assert (await query.get(created.id)).login == "a"
    await harness.close()


async def test_a_store_sealed_under_a_recreated_key_file_is_refused_untouched(tmp_path: Path) -> None:
    first = sqlite_store(tmp_path, documents=["things"])
    await first.ctx.document.command(_spec()).create(ThingCreate(login="a"))
    await first.close()
    before = {p.name: p.read_bytes() for p in tmp_path.iterdir()}

    second = sqlite_store(tmp_path, documents=["things"], master=OTHER_MASTER)

    with pytest.raises(CoreException) as refused:
        await second.ctx.document.query(_spec()).count()

    assert refused.value.code == "sqlite_store_unopenable"
    await second.close()
    assert {p.name: p.read_bytes() for p in tmp_path.iterdir()} == before


@pytest.mark.parametrize(
    ("kwargs", "code"),
    [
        ({"history_enabled": True}, "sqlite_document_history_unsupported"),
        (
            {"encryption": FieldEncryption(encrypted=frozenset({"secret"}))},
            "sqlite_document_field_encryption_unsupported",
        ),
    ],
    ids=["history", "field_encryption"],
)
def test_a_spec_the_store_cannot_keep_is_refused_when_its_port_is_built(
    store: SqliteStoreHarness, kwargs: dict[str, object], code: str
) -> None:
    with pytest.raises(CoreException) as refused:
        store.ctx.document.command(_spec(**kwargs))

    assert refused.value.code == code
    assert refused.value.kind is ExceptionKind.CONFIGURATION


def test_a_storage_guarantee_is_refused_when_the_spec_resolves(store: SqliteStoreHarness) -> None:
    spec = _spec(guarantees=(UniqueTogether(fields=("login",)),))

    with pytest.raises(CoreException) as refused:
        store.ctx.document.command(spec)

    assert refused.value.code.endswith("guarantee_unsupported")


def test_a_port_with_no_keyring_is_refused(tmp_path: Path) -> None:
    ctx = context_from_modules(
        SqliteDepsModule(client=SqliteClient(directory=tmp_path), documents="things", tx=TX)
    )

    for build in (lambda: ctx.document.query(_spec()), lambda: ctx.document.command(_spec())):
        with pytest.raises(CoreException) as refused:
            build()

        assert refused.value.code == "core.crypto.payload_cipher_missing"


async def test_aggregates_and_update_matching_are_refused_at_call_time(store: SqliteStoreHarness) -> None:
    query = store.ctx.document.query(_spec())

    with pytest.raises(CoreException) as aggregates:
        await query.aggregate_many(  # type: ignore[attr-defined]
            {"$groups": {"login": "login"}, "$computed": {"n": {"$count": None}}}
        )

    assert aggregates.value.code == "query_feature_unsupported"

    with pytest.raises(CoreException) as matching:
        await store.ctx.document.command(_spec()).update_matching(
            {"$values": {"login": "a"}}, ThingUpdate(note="n")
        )

    assert matching.value.code == "core.document.update_matching_unsupported"


def test_a_series_named_like_the_store_file_is_refused(tmp_path: Path) -> None:
    with pytest.raises(CoreException) as refused:
        SqliteDepsModule(client=SqliteClient(directory=tmp_path), series=["State"], store="state")

    assert refused.value.code == "sqlite_store_kind_clash"


def test_a_store_name_too_long_for_its_counters_file_is_refused(tmp_path: Path) -> None:
    store = "s" * 120  # a safe name itself, but "<store>.counters" is 129 characters

    with pytest.raises(CoreException) as refused:
        SqliteDepsModule(client=SqliteClient(directory=tmp_path), counters=["c"], store=store)

    assert refused.value.code == "sqlite_store_name_unsafe"


async def test_a_damaged_row_cell_fails_the_read_of_its_spec(tmp_path: Path) -> None:
    first = sqlite_store(tmp_path, documents=["things"])
    await first.ctx.document.command(_spec()).create(ThingCreate(login="a"))
    await first.close()

    with sqlite3.connect(tmp_path / "state.db") as conn:
        conn.execute("UPDATE documents SET blob = 'text, not a blob'")
    conn.close()
    os.chmod(tmp_path / "state.db", 0o600)
    second = sqlite_store(tmp_path, documents=["things"])

    with pytest.raises(CoreException) as unreadable:
        await second.ctx.document.query(_spec()).find_many()

    assert unreadable.value.code == "sqlite_row_unreadable"
    await second.close()


async def test_a_signed_cursor_is_bound_to_the_filter_it_was_minted_for(
    store: SqliteStoreHarness,
) -> None:
    command, query = store.ctx.document.command(_spec()), store.ctx.document.query(_spec())

    for login in ("a", "b", "c"):
        await command.create(ThingCreate(login=login, note="n"))

    with bind_cursor_signer(CursorTokenSigner(secret=b"k" * 32)):
        first = await query.find_cursor({"$values": {"note": "n"}}, cursor={"limit": 1})
        nxt = await query.find_cursor(
            {"$values": {"note": "n"}}, cursor={"limit": 1, "after": first.next_cursor}
        )

        with pytest.raises(CoreException) as refused:
            await query.find_cursor(
                {"$values": {"note": "other"}}, cursor={"limit": 1, "after": first.next_cursor}
            )

    assert [row.login for row in [*first.hits, *nxt.hits]] == ["a", "b"]
    assert (refused.value.kind, refused.value.code) == (ExceptionKind.VALIDATION, "core.validation")


async def test_a_spec_with_no_update_command_refuses_updates_as_the_other_stores_do(
    store: SqliteStoreHarness,
) -> None:
    spec = DocumentSpec(
        name="things", read=ThingRead, write=DocumentWriteTypes(domain=Thing, create_cmd=ThingCreate)
    )
    command = store.ctx.document.command(spec)
    row = await command.create(ThingCreate(login="a"))

    for call in (
        lambda: command.update(row.id, row.rev, ThingUpdate(note="n")),
        lambda: command.upsert(row.id, ThingCreate(login="a"), ThingUpdate(note="n")),
    ):
        with pytest.raises(CoreException) as refused:
            await call()

        assert refused.value.kind is ExceptionKind.INTERNAL
        assert "Update command type is not supported" in refused.value.summary

    assert (await store.ctx.document.query(_spec()).get(row.id)).note is None


async def test_a_read_only_spec_reads_the_rows_and_has_no_command_port(
    store: SqliteStoreHarness,
) -> None:
    row = await store.ctx.document.command(_spec()).create(ThingCreate(login="a"))
    read_only = DocumentSpec(name="things", read=ThingRead)

    assert (await store.ctx.document.query(read_only).get(row.id)).login == "a"

    with pytest.raises(CoreException) as refused:
        await store.ctx.document.command(read_only).create(ThingCreate(login="b"))

    assert refused.value.kind is ExceptionKind.CONFIGURATION


@pytest.mark.parametrize(
    "payload", [b"{not json", b'{"login": {"$": ["o", [1]]}}'], ids=["not json", "a bad tag"]
)
async def test_a_row_whose_payload_does_not_decode_fails_the_read_of_its_spec(
    tmp_path: Path, payload: bytes
) -> None:
    first = sqlite_store(tmp_path, documents=["things"])
    row = await first.ctx.document.command(_spec()).create(ThingCreate(login="a"))
    aad = documents_file(first.client, "state").aad("doc", "things", str(row.id))
    # Sealed under the right key and place, so only the payload itself is wrong.
    blob = await first.ctx.deps.provide(KeyringDepKey).encrypt(payload, tenant=None, aad=aad)
    await first.close()

    with sqlite3.connect(tmp_path / "state.db") as conn:
        conn.execute("UPDATE documents SET blob = ?", (blob,))
    conn.close()
    second = sqlite_store(tmp_path, documents=["things"])

    with pytest.raises(CoreException) as unreadable:
        await second.ctx.document.query(_spec()).find_many()

    assert unreadable.value.code == "sqlite_row_unreadable"
    assert unreadable.value.details["reason"] == "its payload is malformed"
    await second.close()


async def test_a_key_service_failure_opening_a_row_is_not_called_damage(
    store: SqliteStoreHarness, monkeypatch: pytest.MonkeyPatch
) -> None:
    await store.ctx.document.command(_spec()).create(ThingCreate(login="a"))
    cipher = store.ctx.deps.provide(KeyringDepKey)

    async def unreachable(*args: object, **kwargs: object) -> bytes:
        raise exc.infrastructure("the key service is unreachable", code="kms_unreachable")

    monkeypatch.setattr(type(cipher), "decrypt", unreachable)

    with pytest.raises(CoreException) as failed:
        await store.ctx.document.query(_spec()).find_many()

    assert failed.value.code == "kms_unreachable"


async def test_the_gateways_refuse_calls_their_ports_never_make(store: SqliteStoreHarness) -> None:
    command = store.ctx.document.command(_spec())
    row = await command.create(ThingCreate(login="a"))
    adapter = backend_of(command)
    read, write = adapter.read_gw, adapter.write_gw  # type: ignore[attr-defined]
    groups = {"$groups": {"login": "login"}, "$computed": {"n": {"$count": None}}}
    note = ThingUpdate(note="n")
    unsupported = (ExceptionKind.PRECONDITION, "query_feature_unsupported")
    precondition = (ExceptionKind.PRECONDITION, "core.precondition")
    refusals = [
        (lambda: read.find_many(aggregates=groups), unsupported),
        (lambda: read.count_aggregates(None, aggregates=groups), unsupported),
        (lambda: read.find_many(return_model=ThingRead, return_fields=["login"]), precondition),
        (lambda: write.update_many([row.id, row.id], [note, note], revs=[1, 1]), precondition),
        (lambda: write.update_many([row.id], [], revs=[1]), (ExceptionKind.INTERNAL, "core.internal")),
        (lambda: write.touch_many([row.id], revs=[]), precondition),
    ]

    for call, expected in refusals:
        with pytest.raises(CoreException) as refused:
            await call()

        assert (refused.value.kind, refused.value.code) == expected

    stored = await store.ctx.document.query(_spec()).get(row.id)
    assert (stored.rev, stored.note) == (1, None), "no refused call wrote anything"
