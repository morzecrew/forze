"""Re-sealing sealed SQLite stores under the keyring's current key."""

from __future__ import annotations

import sqlite3
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest

import forze_sqlite
from forze.application.contracts.counter import CounterSpec
from forze.application.contracts.crypto import KeyRef, StaticKeyDirectory
from forze.application.contracts.crypto.deps import KeyringDepKey
from forze.application.contracts.document import DocumentSpec, DocumentWriteTypes
from forze.application.execution import CryptoDepsModule
from forze.base.exceptions import CoreException, exc
from forze.domain.models import BaseDTO, CreateDocumentCmd, Document, ReadDocument
from forze.testing import context_from_deps
from forze_kms.local import LockableKeyManagement
from forze_sqlite import SqliteClient, SqliteDepsModule
from forze_sqlite.execution.deps.module import documents_file
from forze_sqlite.kernel.payload import encode_payload
from forze_sqlite.kernel.sealed import id_ref, token_ref
from tests.support.sqlite_store import SqliteStoreHarness

# ----------------------- #

K1 = bytes(range(32))
K2 = bytes(range(2, 34))
K3 = bytes(range(3, 35))


class ThingCreate(CreateDocumentCmd):
    login: str
    note: str | None = None


class Thing(Document):
    login: str
    note: str | None = None


class ThingRead(ReadDocument):
    login: str
    note: str | None = None


class ThingUpdate(BaseDTO):
    login: str | None = None
    note: str | None = None


DOC_SPEC = DocumentSpec(
    name="things",
    read=ThingRead,
    write=DocumentWriteTypes(domain=Thing, create_cmd=ThingCreate, update_cmd=ThingUpdate),
)
COUNTER_SPEC = CounterSpec(name="lockout")


def _store(
    directory: Path,
    *,
    master: dict[str, bytes],
    key_id: str,
    previous: str | None = None,
    documents: tuple[str, ...] = ("things",),
    counters: tuple[str, ...] = ("lockout",),
) -> SqliteStoreHarness:
    client = SqliteClient(directory=directory)
    kms = LockableKeyManagement()
    kms.unlock(dict(master))
    ctx = context_from_deps(
        CryptoDepsModule(
            kms=kms,
            directory=StaticKeyDirectory(
                key_ref=KeyRef(key_id=key_id),
                previous_key_ref=None if previous is None else KeyRef(key_id=previous),
            ),
        )(),
        SqliteDepsModule(
            client=client,
            store="state",
            documents=frozenset(documents),
            counters=frozenset(counters),
            tx=frozenset({"sqlite"}),
        )(),
    )

    return SqliteStoreHarness(client=client, kms=kms, ctx=ctx)


def _cipher(harness: SqliteStoreHarness) -> Any:
    return harness.ctx.deps.provide(KeyringDepKey)


def _cipher_for(master: dict[str, bytes], key_id: str) -> Any:
    kms = LockableKeyManagement()
    kms.unlock(dict(master))
    ctx = context_from_deps(
        CryptoDepsModule(
            kms=kms,
            directory=StaticKeyDirectory(key_ref=KeyRef(key_id=key_id)),
        )()
    )

    return ctx.deps.provide(KeyringDepKey)


def _bytes_by_name(directory: Path) -> dict[str, bytes]:
    return {path.name: path.read_bytes() for path in directory.iterdir()}


def _counters_file(harness: SqliteStoreHarness) -> Any:
    from forze_sqlite.execution.deps.module import counters_file

    return counters_file(harness.client, "state")


async def _populate_documents(
    harness: SqliteStoreHarness, logins: tuple[str, ...] = ("alice",)
) -> list[Thing]:
    command = harness.ctx.document.command(DOC_SPEC)

    return [
        await command.create(ThingCreate(login=login, note=f"note-{login}")) for login in logins
    ]


async def _populate_counter(harness: SqliteStoreHarness) -> None:
    await harness.ctx.counter(COUNTER_SPEC).incr(by=3, suffix="login", ttl=timedelta(days=1))


class _FailOnEncrypt:
    def __init__(self, inner: Any, *, fail_on: int) -> None:
        self.inner = inner
        self.fail_on = fail_on
        self.calls = 0

    async def encrypt(self, plaintext: bytes, *, tenant: Any, aad: bytes = b"") -> bytes:
        self.calls += 1

        if self.calls == self.fail_on:
            raise exc.infrastructure("the key service is unreachable", code="kms_unreachable")

        return await self.inner.encrypt(plaintext, tenant=tenant, aad=aad)

    async def decrypt(self, blob: bytes, *, aad: bytes = b"", tenant: Any = None) -> bytes:
        return await self.inner.decrypt(blob, aad=aad, tenant=tenant)


# ....................... #


async def test_a_store_follows_master_key_rotation(tmp_path: Path) -> None:
    first = _store(tmp_path, master={"k1": K1}, key_id="k1")
    (created,) = await _populate_documents(first)
    await _populate_counter(first)
    await first.close()

    with sqlite3.connect(tmp_path / "state.db") as conn:
        doc_rows = conn.execute("SELECT spec, ref, blob FROM documents").fetchall()
    with sqlite3.connect(tmp_path / "state.counters.db") as conn:
        ((before_expires_at,),) = conn.execute("SELECT expires_at FROM counters").fetchall()

    overlap = _store(tmp_path, master={"k1": K1, "k2": K2}, key_id="k2", previous="k1")
    report = await forze_sqlite.reseal_sqlite_store(overlap.ctx, store="state")

    assert report.resealed == len(doc_rows) + 1
    assert report.unreadable == ()
    await overlap.close()

    only_new = _store(tmp_path, master={"k2": K2}, key_id="k2")
    found = await only_new.ctx.document.query(DOC_SPEC).get(created.id)
    assert (found.id, found.login, found.note) == (created.id, "alice", "note-alice")
    counter = only_new.ctx.counter(COUNTER_SPEC)
    assert await counter.incr(by=0, suffix="login") == 3
    entries = await only_new.ctx.counter.admin(COUNTER_SPEC).list_counters()
    assert [(entry.suffix, entry.value) for entry in entries] == [("login", 3)]
    await only_new.close()

    with sqlite3.connect(tmp_path / "state.counters.db") as conn:
        ((after_expires_at,),) = conn.execute("SELECT expires_at FROM counters").fetchall()

    assert after_expires_at == before_expires_at


async def test_a_store_follows_a_second_rotation_with_k1_gone(tmp_path: Path) -> None:
    first = _store(tmp_path, master={"k1": K1}, key_id="k1")
    (created,) = await _populate_documents(first)
    await _populate_counter(first)
    await first.close()

    overlap = _store(tmp_path, master={"k1": K1, "k2": K2}, key_id="k2", previous="k1")
    assert (await forze_sqlite.reseal_sqlite_store(overlap.ctx)).unreadable == ()
    await overlap.close()

    second = _store(tmp_path, master={"k2": K2, "k3": K3}, key_id="k3", previous="k2")
    report = await forze_sqlite.reseal_sqlite_store(second.ctx)
    assert report.resealed == 2
    assert report.unreadable == ()
    await second.close()

    only_new = _store(tmp_path, master={"k3": K3}, key_id="k3")
    found = await only_new.ctx.document.query(DOC_SPEC).get(created.id)
    assert (found.id, found.login, found.note) == (created.id, "alice", "note-alice")
    assert await only_new.ctx.counter(COUNTER_SPEC).incr(by=0, suffix="login") == 3
    await only_new.close()

    old = _store(tmp_path, master={"k1": K1}, key_id="k1")
    with pytest.raises(CoreException) as refused:
        await old.ctx.document.query(DOC_SPEC).count()
    assert refused.value.code == "sqlite_store_unopenable"
    await old.close()


async def test_reseal_keeps_refs_and_token_key_value(tmp_path: Path) -> None:
    first = _store(tmp_path, master={"k1": K1}, key_id="k1")
    (created,) = await _populate_documents(first)
    await _populate_counter(first)
    file = documents_file(first.client, "state")
    token_key = await file.ready(_cipher(first), first.kms)
    before_doc = await first.ctx.document.query(DOC_SPEC).get(created.id)
    await first.close()

    with sqlite3.connect(tmp_path / "state.db") as conn:
        docs_before = conn.execute(
            "SELECT spec, ref, blob FROM documents ORDER BY spec, ref"
        ).fetchall()
        token_before = conn.execute(
            "SELECT value FROM forze_store WHERE key = 'token_key'"
        ).fetchone()[0]
    with sqlite3.connect(tmp_path / "state.counters.db") as conn:
        counters_before = conn.execute(
            "SELECT spec, ref, expires_at, blob FROM counters ORDER BY spec, ref"
        ).fetchall()

    overlap = _store(tmp_path, master={"k1": K1, "k2": K2}, key_id="k2", previous="k1")
    assert (await forze_sqlite.reseal_sqlite_store(overlap.ctx)).unreadable == ()
    await overlap.close()

    with sqlite3.connect(tmp_path / "state.db") as conn:
        docs_after = conn.execute(
            "SELECT spec, ref, blob FROM documents ORDER BY spec, ref"
        ).fetchall()
        token_after = conn.execute(
            "SELECT value FROM forze_store WHERE key = 'token_key'"
        ).fetchone()[0]
    with sqlite3.connect(tmp_path / "state.counters.db") as conn:
        counters_after = conn.execute(
            "SELECT spec, ref, expires_at, blob FROM counters ORDER BY spec, ref"
        ).fetchall()

    assert [(spec, ref) for spec, ref, _ in docs_after] == [
        (spec, ref) for spec, ref, _ in docs_before
    ]
    assert all(after[2] != before[2] for after, before in zip(docs_after, docs_before, strict=True))
    assert [(spec, ref, exp) for spec, ref, exp, _ in counters_after] == [
        (spec, ref, exp) for spec, ref, exp, _ in counters_before
    ]
    assert all(
        after[3] != before[3] for after, before in zip(counters_after, counters_before, strict=True)
    )
    assert token_after != token_before

    only_new = _store(tmp_path, master={"k2": K2}, key_id="k2")
    reopened = await documents_file(only_new.client, "state").ready(_cipher(only_new), only_new.kms)
    assert reopened == token_key
    after_doc = await only_new.ctx.document.query(DOC_SPEC).get(created.id)
    assert (after_doc.id, after_doc.rev, after_doc.login, after_doc.note) == (
        before_doc.id,
        before_doc.rev,
        before_doc.login,
        before_doc.note,
    )
    await only_new.close()


async def test_a_row_that_does_not_open_is_reported_and_left_in_place(tmp_path: Path) -> None:
    first = _store(tmp_path, master={"k1": K1}, key_id="k1", counters=())
    alice, bob = await _populate_documents(first, ("alice", "bob"))
    file = documents_file(first.client, "state")
    token_key = await file.ready(_cipher(first), first.kms)
    bad_ref = id_ref(token_key, "things", alice.id)
    good_ref = id_ref(token_key, "things", bob.id)
    await first.close()

    with sqlite3.connect(tmp_path / "state.db") as conn:
        blobs = dict(conn.execute("SELECT ref, blob FROM documents").fetchall())
        good_blob = blobs[good_ref]
        bad_blob = b"corrupted ciphertext"
        conn.execute("UPDATE documents SET blob = ? WHERE ref = ?", (bad_blob, bad_ref))

    overlap = _store(tmp_path, master={"k1": K1, "k2": K2}, key_id="k2", previous="k1", counters=())
    report = await forze_sqlite.reseal_sqlite_store(overlap.ctx)
    assert report.resealed == 1
    assert len(report.unreadable) == 1
    entry = report.unreadable[0]
    assert (entry.file, entry.spec, entry.ref_hex) == ("state", "things", bad_ref.hex())
    assert entry.code
    assert str(alice.id) not in repr(report)
    assert str(bob.id) not in repr(report)
    await overlap.close()

    with sqlite3.connect(tmp_path / "state.db") as conn:
        after = dict(conn.execute("SELECT ref, blob FROM documents").fetchall())
    assert after[bad_ref] == bad_blob
    assert after[good_ref] != good_blob

    only_new = _store(tmp_path, master={"k2": K2}, key_id="k2", counters=())
    good = await only_new.ctx.document.query(DOC_SPEC).get(bob.id)
    assert good.login == "bob"
    with pytest.raises(CoreException) as unreadable:
        await only_new.ctx.document.query(DOC_SPEC).get(alice.id)
    assert unreadable.value.code == "sqlite_row_unreadable"
    await only_new.close()


async def test_reseal_reports_document_rows_it_cannot_read(tmp_path: Path) -> None:
    first = _store(tmp_path, master={"k1": K1}, key_id="k1", counters=())
    (created,) = await _populate_documents(first)
    file = documents_file(first.client, "state")
    token_key = await file.ready(_cipher(first), first.kms)
    ref = id_ref(token_key, "things", created.id)
    aad = file.aad("doc", "things", str(created.id))
    malformed = await _cipher(first).encrypt(b"{not json", tenant=None, aad=aad)
    await first.close()

    with sqlite3.connect(tmp_path / "state.db") as conn:
        conn.execute("UPDATE documents SET blob = 'not a blob'")
    overlap = _store(tmp_path, master={"k1": K1, "k2": K2}, key_id="k2", previous="k1", counters=())
    report = await forze_sqlite.reseal_sqlite_store(overlap.ctx)
    assert report.resealed == 0
    assert [(entry.file, entry.spec, entry.ref_hex) for entry in report.unreadable] == [
        ("state", "things", ref.hex())
    ]
    await overlap.close()

    with sqlite3.connect(tmp_path / "state.db") as conn:
        conn.execute("UPDATE documents SET blob = ?", (malformed,))
    overlap = _store(tmp_path, master={"k1": K1, "k2": K2}, key_id="k2", previous="k1", counters=())
    report = await forze_sqlite.reseal_sqlite_store(overlap.ctx)
    assert report.resealed == 0
    assert report.unreadable[0].code == "sqlite_row_unreadable"
    await overlap.close()

    with sqlite3.connect(tmp_path / "state.db") as conn:
        conn.execute("UPDATE documents SET ref = 'not a blob'")
    overlap = _store(tmp_path, master={"k1": K1, "k2": K2}, key_id="k2", previous="k1", counters=())
    report = await forze_sqlite.reseal_sqlite_store(overlap.ctx)
    assert report.resealed == 0
    assert len(report.unreadable) == 1
    assert report.unreadable[0].ref_hex == repr("not a blob")
    await overlap.close()

    with sqlite3.connect(tmp_path / "state.db") as conn:
        conn.execute("UPDATE documents SET ref = ?", (b"x" * 32,))
    overlap = _store(tmp_path, master={"k1": K1, "k2": K2}, key_id="k2", previous="k1", counters=())
    report = await forze_sqlite.reseal_sqlite_store(overlap.ctx)
    assert report.resealed == 0
    assert len(report.unreadable) == 1
    assert report.unreadable[0].ref_hex == (b"x" * 32).hex()
    assert report.unreadable[0].code == "sqlite_row_unreadable"
    await overlap.close()


async def test_a_counter_row_that_does_not_open_is_reported_and_left_in_place(
    tmp_path: Path,
) -> None:
    first = _store(tmp_path, master={"k1": K1}, key_id="k1", documents=())
    counter = first.ctx.counter(COUNTER_SPEC)
    await counter.incr(by=7, suffix="bad")
    await counter.incr(by=2, suffix="good")
    file = _counters_file(first)
    token_key = await file.ready(_cipher(first), first.kms)
    bad_ref = token_ref(token_key, "lockout", "bad")
    good_ref = token_ref(token_key, "lockout", "good")
    await first.close()

    with sqlite3.connect(tmp_path / "state.counters.db") as conn:
        blobs = dict(conn.execute("SELECT ref, blob FROM counters").fetchall())
        good_blob = blobs[good_ref]
        bad_blob = b"corrupted ciphertext"
        conn.execute("UPDATE counters SET blob = ? WHERE ref = ?", (bad_blob, bad_ref))

    overlap = _store(
        tmp_path,
        master={"k1": K1, "k2": K2},
        key_id="k2",
        previous="k1",
        documents=(),
    )
    report = await forze_sqlite.reseal_sqlite_store(overlap.ctx)
    assert report.resealed == 1
    assert len(report.unreadable) == 1
    entry = report.unreadable[0]
    assert (entry.file, entry.spec, entry.ref_hex) == (
        "state.counters",
        "lockout",
        bad_ref.hex(),
    )
    assert entry.code
    await overlap.close()

    with sqlite3.connect(tmp_path / "state.counters.db") as conn:
        after = dict(conn.execute("SELECT ref, blob FROM counters").fetchall())
    assert after[bad_ref] == bad_blob
    assert after[good_ref] != good_blob

    only_new = _store(tmp_path, master={"k2": K2}, key_id="k2", documents=())
    with pytest.raises(CoreException) as unreadable:
        await only_new.ctx.counter.admin(COUNTER_SPEC).list_counters()
    assert unreadable.value.code == "sqlite_row_unreadable"
    await only_new.close()


@pytest.mark.parametrize(
    "damage",
    ["not a blob", "bad ref", "bad spec", "not json", "missing value", "wrong shape"],
)
async def test_reseal_reports_counter_rows_with_bad_cells_or_payloads(
    tmp_path: Path, damage: str
) -> None:
    first = _store(tmp_path, master={"k1": K1}, key_id="k1", documents=())
    await first.ctx.counter(COUNTER_SPEC).incr(by=1, suffix="s")
    file = _counters_file(first)
    token_key = await file.ready(_cipher(first), first.kms)
    ref = token_ref(token_key, "lockout", "s")
    aad = file.aad("counter", "lockout", ref.hex())
    cipher = _cipher(first)
    payloads = {
        "not json": b"{not json",
        "missing value": encode_payload({"suffix": "s"}),
        "wrong shape": encode_payload({"suffix": "s", "value": "1"}),
    }
    blobs = {
        name: await cipher.encrypt(payload, tenant=None, aad=aad)
        for name, payload in payloads.items()
    }
    await first.close()

    with sqlite3.connect(tmp_path / "state.counters.db") as conn:
        if damage == "not a blob":
            conn.execute("UPDATE counters SET blob = 'not a blob'")
        elif damage == "bad ref":
            conn.execute("UPDATE counters SET ref = 'bad ref'")
        elif damage == "bad spec":
            conn.execute("UPDATE counters SET spec = x'00'")
        else:
            conn.execute("UPDATE counters SET blob = ?", (blobs[damage],))

    overlap = _store(
        tmp_path,
        master={"k1": K1, "k2": K2},
        key_id="k2",
        previous="k1",
        documents=(),
    )
    report = await forze_sqlite.reseal_sqlite_store(overlap.ctx)
    assert report.resealed == 0
    assert len(report.unreadable) == 1
    assert report.unreadable[0].code == "sqlite_row_unreadable"
    await overlap.close()


@pytest.mark.parametrize("target", ["documents", "counters"])
async def test_reseal_rolls_back_when_it_cannot_finish(tmp_path: Path, target: str) -> None:
    if target == "documents":
        first = _store(tmp_path, master={"k1": K1}, key_id="k1", counters=())
        created = await _populate_documents(first, ("alice", "bob"))
        path = tmp_path / "state.db"
    else:
        first = _store(tmp_path, master={"k1": K1}, key_id="k1", documents=())
        counter = first.ctx.counter(COUNTER_SPEC)
        await counter.incr(by=1, suffix="a")
        await counter.incr(by=2, suffix="b")
        path = tmp_path / "state.counters.db"
    await first.close()
    before = path.read_bytes()

    overlap = _store(
        tmp_path,
        master={"k1": K1, "k2": K2},
        key_id="k2",
        previous="k1",
        documents=() if target == "counters" else ("things",),
        counters=() if target == "documents" else ("lockout",),
    )
    file = (
        documents_file(overlap.client, "state")
        if target == "documents"
        else _counters_file(overlap)
    )
    failing = _FailOnEncrypt(_cipher(overlap), fail_on=3)

    with pytest.raises(CoreException) as failed:
        await file.reseal(failing, overlap.kms)

    assert failed.value.code == "kms_unreachable"
    await overlap.close()
    assert path.read_bytes() == before

    old = _store(
        tmp_path,
        master={"k1": K1},
        key_id="k1",
        documents=() if target == "counters" else ("things",),
        counters=() if target == "documents" else ("lockout",),
    )
    if target == "documents":
        found = [await old.ctx.document.query(DOC_SPEC).get(document.id) for document in created]
        assert sorted(entry.login for entry in found) == ["alice", "bob"]
    else:
        entries = await old.ctx.counter.admin(COUNTER_SPEC).list_counters()
        assert sorted((entry.suffix, entry.value) for entry in entries) == [
            ("a", 1),
            ("b", 2),
        ]
    await old.close()


@pytest.mark.parametrize("target", ["documents", "counters"])
async def test_reseal_propagates_a_row_sealed_under_an_unnamed_key(
    tmp_path: Path, target: str
) -> None:
    if target == "documents":
        first = _store(tmp_path, master={"k1": K1}, key_id="k1", counters=())
        (created,) = await _populate_documents(first)
        file = documents_file(first.client, "state")
        token_key = await file.ready(_cipher(first), first.kms)
        ref = id_ref(token_key, "things", created.id)
        aad = file.aad("doc", "things", str(created.id))
        foreign_blob = await _cipher_for({"k3": K3}, "k3").encrypt(
            b'{"id": "x"}', tenant=None, aad=aad
        )
        table, path = "documents", tmp_path / "state.db"
    else:
        first = _store(tmp_path, master={"k1": K1}, key_id="k1", documents=())
        await first.ctx.counter(COUNTER_SPEC).incr(by=1, suffix="s")
        file = _counters_file(first)
        token_key = await file.ready(_cipher(first), first.kms)
        ref = token_ref(token_key, "lockout", "s")
        aad = file.aad("counter", "lockout", ref.hex())
        foreign_blob = await _cipher_for({"k3": K3}, "k3").encrypt(
            b'{"suffix":"s","value":1}', tenant=None, aad=aad
        )
        table, path = "counters", tmp_path / "state.counters.db"
    await first.close()

    with sqlite3.connect(path) as conn:
        conn.execute(f"UPDATE {table} SET blob = ? WHERE ref = ?", (foreign_blob, ref))
    before = path.read_bytes()

    overlap = _store(
        tmp_path,
        master={"k1": K1, "k2": K2},
        key_id="k2",
        previous="k1",
        documents=() if target == "counters" else ("things",),
        counters=() if target == "documents" else ("lockout",),
    )
    reseal_file = (
        documents_file(overlap.client, "state")
        if target == "documents"
        else _counters_file(overlap)
    )

    with pytest.raises(CoreException) as refused:
        await reseal_file.reseal(_cipher(overlap), overlap.kms)

    assert refused.value.code == "core.crypto.key_id_unauthorized"
    await overlap.close()
    assert path.read_bytes() == before


async def test_reseal_propagates_an_unexpected_ref_decoding_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    first = _store(tmp_path, master={"k1": K1}, key_id="k1", counters=())
    await _populate_documents(first)
    await first.close()
    path = tmp_path / "state.db"
    before = path.read_bytes()

    overlap = _store(tmp_path, master={"k1": K1, "k2": K2}, key_id="k2", previous="k1", counters=())

    def boom(*args: object, **kwargs: object) -> Any:
        raise RuntimeError("unexpected ref failure")

    monkeypatch.setattr("forze_sqlite.adapters.documents.ref_id", boom)
    file = documents_file(overlap.client, "state")

    with pytest.raises(RuntimeError, match="unexpected ref failure"):
        await file.reseal(_cipher(overlap), overlap.kms)

    await overlap.close()
    assert path.read_bytes() == before


async def test_reseal_refuses_locked_keys_and_leaves_file_untouched(tmp_path: Path) -> None:
    first = _store(tmp_path, master={"k1": K1}, key_id="k1")
    (created,) = await _populate_documents(first)
    await _populate_counter(first)
    await first.close()
    before = _bytes_by_name(tmp_path)

    overlap = _store(tmp_path, master={"k1": K1, "k2": K2}, key_id="k2", previous="k1")
    await documents_file(overlap.client, "state").ready(_cipher(overlap), overlap.kms)
    overlap.kms.lock()

    with pytest.raises(CoreException) as locked:
        await forze_sqlite.reseal_sqlite_store(overlap.ctx)

    assert locked.value.code == "core.crypto.locked"
    assert _bytes_by_name(tmp_path) == before
    await overlap.close()

    overlap = _store(tmp_path, master={"k1": K1, "k2": K2}, key_id="k2", previous="k1")
    overlap.kms.lock()
    overlap.kms.unlock({"k1": K1, "k2": K2})
    report = await forze_sqlite.reseal_sqlite_store(overlap.ctx)
    assert report.resealed == 2
    assert report.unreadable == ()
    await overlap.close()

    only_new = _store(tmp_path, master={"k2": K2}, key_id="k2")
    found = await only_new.ctx.document.query(DOC_SPEC).get(created.id)
    assert found.login == "alice"
    assert await only_new.ctx.counter(COUNTER_SPEC).incr(by=0, suffix="login") == 3
    await only_new.close()


async def test_reseal_of_a_missing_file_does_nothing(tmp_path: Path) -> None:
    harness = _store(tmp_path, master={"k1": K1}, key_id="k1")

    documents_report = await documents_file(harness.client, "state").reseal(_cipher(harness))
    assert documents_report.resealed == 0
    assert documents_report.unreadable == ()
    counters_report = await _counters_file(harness).reseal(_cipher(harness))
    assert counters_report.resealed == 0
    assert counters_report.unreadable == ()
    report = await forze_sqlite.reseal_sqlite_store(harness.ctx)
    assert report.resealed == 0
    assert report.unreadable == ()
    assert not _bytes_by_name(tmp_path)
    await harness.close()
