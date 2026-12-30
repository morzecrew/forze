"""Read-only verify of sealed SQLite stores: documents, counters and token keys."""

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
from forze.base.exceptions import CoreException, ExceptionKind, exc
from forze.domain.models import BaseDTO, CreateDocumentCmd, Document, ReadDocument
from forze.testing import context_from_deps
from forze_kms.local import LockableKeyManagement
from forze_sqlite import SqliteClient, SqliteDepsModule, verify_sqlite_store
from forze_sqlite.execution.deps.module import counters_file, documents_file
from forze_sqlite.kernel.sealed import id_ref, token_ref
from tests.support.crypto_migration_conformance import WHOLE
from tests.support.sqlite_store import SqliteStoreHarness

# ----------------------- #

K1 = bytes(range(32))
K2 = bytes(range(2, 34))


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


async def _populate(harness: SqliteStoreHarness) -> Any:
    command = harness.ctx.document.command(DOC_SPEC)
    created = [
        await command.create(ThingCreate(login=login, note=f"note-{login}"))
        for login in ("alice", "bob")
    ]
    await harness.ctx.counter(COUNTER_SPEC).incr(by=3, suffix="login", ttl=timedelta(days=1))
    return created


def _cipher(harness: SqliteStoreHarness) -> Any:
    return harness.ctx.deps.provide(KeyringDepKey)


# ....................... #


async def test_verify_proves_documents_counters_and_token_keys_under_target(
    tmp_path: Path,
) -> None:
    first = _store(tmp_path, master={"k1": K1}, key_id="k1")
    await _populate(first)
    await first.close()

    overlap = _store(tmp_path, master={"k1": K1, "k2": K2}, key_id="k2", previous="k1")
    before = await verify_sqlite_store(overlap.ctx, suites={WHOLE}, key=KeyRef(key_id="k2"))

    assert not before.passed
    assert before.failures == ("off_target",)
    # 2 document rows + 1 counter row + the 2 files' token keys.
    assert (before.read, before.off_target) == (5, 5)
    await overlap.close()

    overlap = _store(tmp_path, master={"k1": K1, "k2": K2}, key_id="k2", previous="k1")
    assert (await forze_sqlite.reseal_sqlite_store(overlap.ctx)).unreadable == ()

    after = await verify_sqlite_store(overlap.ctx, suites={WHOLE}, key=KeyRef(key_id="k2"))

    assert after.passed
    assert after.failures == ()
    assert (after.read, after.off_target, after.unreadable_items) == (5, 0, ())
    assert {entry.suite for entry in after.envelopes} == {WHOLE}
    await overlap.close()

    only_new = _store(tmp_path, master={"k2": K2}, key_id="k2")
    reopened = await verify_sqlite_store(only_new.ctx, suites={WHOLE}, key=KeyRef(key_id="k2"))
    assert reopened.passed
    await only_new.close()


async def test_verify_leaves_missing_files_missing_and_passes_with_nothing_read(
    tmp_path: Path,
) -> None:
    client = SqliteClient(directory=tmp_path)
    kms = LockableKeyManagement()
    kms.unlock({"k2": K2})
    ctx = context_from_deps(
        CryptoDepsModule(
            kms=kms,
            directory=StaticKeyDirectory(key_ref=KeyRef(key_id="k2")),
        )(),
        SqliteDepsModule(
            client=client,
            store="state",
            documents=frozenset({"things"}),
            counters=frozenset({"lockout"}),
        )(),
    )

    report = await verify_sqlite_store(ctx, suites={WHOLE}, key=KeyRef(key_id="k2"))

    assert report.passed
    assert report.read == 0
    assert not (tmp_path / "state.db").exists()
    assert not (tmp_path / "state.counters.db").exists()
    await client.close()


async def test_verify_fails_a_store_still_under_the_old_key_without_that_key(
    tmp_path: Path,
) -> None:
    first = _store(tmp_path, master={"k1": K1}, key_id="k1")
    await _populate(first)
    await first.close()

    only_new = _store(tmp_path, master={"k2": K2}, key_id="k2")
    report = await verify_sqlite_store(only_new.ctx, suites={WHOLE}, key=KeyRef(key_id="k2"))

    assert not report.passed
    assert "off_target" in report.failures
    assert "unreadable" in report.failures
    await only_new.close()


async def test_verify_reports_damaged_document_and_counter_rows_by_ref_hex(
    tmp_path: Path,
) -> None:
    first = _store(tmp_path, master={"k1": K1}, key_id="k1")
    alice, _bob = await _populate(first)
    docs_file = documents_file(first.client, "state")
    counters_file_ = counters_file(first.client, "state")
    docs_key = await docs_file.ready(_cipher(first), first.kms)
    counters_key = await counters_file_.ready(_cipher(first), first.kms)
    bad_doc_ref = id_ref(docs_key, "things", alice.id)
    bad_counter_ref = token_ref(counters_key, "lockout", "login")
    await first.close()

    overlap = _store(tmp_path, master={"k1": K1, "k2": K2}, key_id="k2", previous="k1")
    assert (await forze_sqlite.reseal_sqlite_store(overlap.ctx)).unreadable == ()
    await overlap.close()

    with sqlite3.connect(tmp_path / "state.db") as conn:
        (bad_doc_blob,) = conn.execute(
            "SELECT blob FROM documents WHERE ref = ?", (bad_doc_ref,)
        ).fetchone()
        conn.execute(
            "UPDATE documents SET blob = ? WHERE ref = ?",
            (bad_doc_blob[:-1] + bytes([bad_doc_blob[-1] ^ 1]), bad_doc_ref),
        )
    with sqlite3.connect(tmp_path / "state.counters.db") as conn:
        (bad_counter_blob,) = conn.execute(
            "SELECT blob FROM counters WHERE ref = ?", (bad_counter_ref,)
        ).fetchone()
        conn.execute(
            "UPDATE counters SET blob = ? WHERE ref = ?",
            (bad_counter_blob[:-1] + bytes([bad_counter_blob[-1] ^ 1]), bad_counter_ref),
        )

    overlap = _store(tmp_path, master={"k1": K1, "k2": K2}, key_id="k2", previous="k1")
    report = await verify_sqlite_store(overlap.ctx, suites={WHOLE}, key=KeyRef(key_id="k2"))

    assert not report.passed
    assert report.failures == ("unreadable",)
    assert {item.id for item in report.unreadable_items} == {
        bad_doc_ref.hex(),
        bad_counter_ref.hex(),
    }
    assert all(item.code for item in report.unreadable_items)
    await overlap.close()


async def test_verify_skips_an_empty_unversioned_file(tmp_path: Path) -> None:
    client = SqliteClient(directory=tmp_path)
    kms = LockableKeyManagement()
    kms.unlock({"k2": K2})
    ctx = context_from_deps(
        CryptoDepsModule(
            kms=kms,
            directory=StaticKeyDirectory(key_ref=KeyRef(key_id="k2")),
        )(),
        SqliteDepsModule(
            client=client,
            store="state",
            documents=frozenset({"things"}),
            counters=frozenset({"lockout"}),
        )(),
    )
    with sqlite3.connect(tmp_path / "state.db"):
        pass

    report = await verify_sqlite_store(ctx, suites={WHOLE}, key=KeyRef(key_id="k2"))

    assert report.passed
    assert report.read == 0
    await client.close()


async def test_verify_reports_a_plaintext_token_key_and_a_bad_token_key_length(
    tmp_path: Path,
) -> None:
    first = _store(tmp_path, master={"k1": K1}, key_id="k1")
    await _populate(first)
    short_sealed = await _cipher(first).encrypt(
        b"short", tenant=None, aad=documents_file(first.client, "state").aad("token_key")
    )
    await first.close()

    with sqlite3.connect(tmp_path / "state.db") as conn:
        conn.execute(
            "UPDATE forze_store SET value = ? WHERE key = 'token_key'",
            (b"plaintext token key",),
        )

    overlap = _store(tmp_path, master={"k1": K1, "k2": K2}, key_id="k2", previous="k1")
    report = await verify_sqlite_store(overlap.ctx, suites={WHOLE}, key=KeyRef(key_id="k2"))

    assert not report.passed
    assert "plaintext" in report.failures
    assert "unreadable" in report.failures
    assert any(
        item.id == "state:token_key" and item.code == "core.crypto.plaintext_rejected"
        for item in report.plaintext_items
    )
    # With no readable token key the document rows cannot derive their ids.
    assert report.unreadable_items
    assert all(item.code == "sqlite_row_unreadable" for item in report.unreadable_items)
    await overlap.close()

    with sqlite3.connect(tmp_path / "state.db") as conn:
        conn.execute(
            "UPDATE forze_store SET value = ? WHERE key = 'token_key'",
            (short_sealed,),
        )

    overlap = _store(tmp_path, master={"k1": K1, "k2": K2}, key_id="k2", previous="k1")
    short = await verify_sqlite_store(overlap.ctx, suites={WHOLE}, key=KeyRef(key_id="k2"))
    assert ("state:token_key", "sqlite_store_unopenable") in [
        (item.id, item.code) for item in short.unreadable_items
    ]
    await overlap.close()


class _FailUnwrap:
    def __init__(self, inner: Any, fail_at: int) -> None:
        self.inner = inner
        self.fail_at = fail_at
        self.calls = 0

    def __getattr__(self, name: str) -> Any:
        return getattr(self.inner, name)

    async def generate_data_key(self, key_ref: Any) -> Any:
        return await self.inner.generate_data_key(key_ref)

    async def unwrap_data_key(self, *, wrapped: bytes, key_ref: Any) -> bytes:
        self.calls += 1
        if self.calls == self.fail_at:
            raise exc.infrastructure("kms unreachable")
        return await self.inner.unwrap_data_key(wrapped=wrapped, key_ref=key_ref)


def _failing_context(harness: SqliteStoreHarness, fail_at: int) -> Any:
    wrapper = _FailUnwrap(harness.kms, fail_at)
    return context_from_deps(
        CryptoDepsModule(
            kms=wrapper,  # type: ignore[arg-type]
            directory=StaticKeyDirectory(
                key_ref=KeyRef(key_id="k2"), previous_key_ref=KeyRef(key_id="k1")
            ),
        )(),
        SqliteDepsModule(
            client=harness.client,
            store="state",
            documents=frozenset({"things"}),
            counters=frozenset({"lockout"}),
            tx=frozenset({"sqlite"}),
        )(),
    )


def _cipher_k2() -> Any:
    kms = LockableKeyManagement()
    kms.unlock({"k2": K2})
    ctx = context_from_deps(
        CryptoDepsModule(kms=kms, directory=StaticKeyDirectory(key_ref=KeyRef(key_id="k2")))()
    )
    return ctx.deps.provide(KeyringDepKey)


async def test_verify_propagates_infrastructure_decrypt_errors(tmp_path: Path) -> None:
    # Token key decrypt failure.
    first = _store(tmp_path, master={"k1": K1}, key_id="k1")
    await _populate(first)
    await first.close()

    overlap = _store(tmp_path, master={"k1": K1, "k2": K2}, key_id="k2", previous="k1")
    ctx = _failing_context(overlap, 1)
    with pytest.raises(CoreException) as caught:
        await verify_sqlite_store(ctx, suites={WHOLE}, key=KeyRef(key_id="k2"))
    assert caught.value.kind is ExceptionKind.INFRASTRUCTURE
    await overlap.close()

    # Document row decrypt failure: the token key is under k2 (one unwrap), the row under k1.
    first = _store(tmp_path, master={"k1": K1}, key_id="k1")
    await _populate(first)
    docs = documents_file(first.client, "state")
    token_key = await docs.ready(_cipher(first), first.kms)
    aad = docs.aad("token_key")
    await first.close()
    sealed = await _cipher_k2().encrypt(token_key, tenant=None, aad=aad)
    with sqlite3.connect(tmp_path / "state.db") as conn:
        conn.execute("UPDATE forze_store SET value = ? WHERE key = 'token_key'", (sealed,))
    overlap = _store(tmp_path, master={"k1": K1, "k2": K2}, key_id="k2", previous="k1")
    ctx = _failing_context(overlap, 2)
    with pytest.raises(CoreException) as caught:
        await verify_sqlite_store(ctx, suites={WHOLE}, key=KeyRef(key_id="k2"))
    assert caught.value.kind is ExceptionKind.INFRASTRUCTURE
    await overlap.close()

    # Counter row decrypt failure: counters only, token key under k2, the row under k1.
    counters_dir = tmp_path / "counters"
    counters_dir.mkdir()
    first = _store(counters_dir, master={"k1": K1}, key_id="k1", documents=())
    await first.ctx.counter(COUNTER_SPEC).incr(by=1, suffix="login")
    counters = counters_file(first.client, "state")
    token_key = await counters.ready(_cipher(first), first.kms)
    aad = counters.aad("token_key")
    await first.close()
    sealed = await _cipher_k2().encrypt(token_key, tenant=None, aad=aad)
    with sqlite3.connect(counters_dir / "state.counters.db") as conn:
        conn.execute("UPDATE forze_store SET value = ? WHERE key = 'token_key'", (sealed,))
    overlap = _store(
        counters_dir, master={"k1": K1, "k2": K2}, key_id="k2", previous="k1", documents=()
    )
    ctx = _failing_context(overlap, 2)
    with pytest.raises(CoreException) as caught:
        await verify_sqlite_store(ctx, suites={WHOLE}, key=KeyRef(key_id="k2"))
    assert caught.value.kind is ExceptionKind.INFRASTRUCTURE
    await overlap.close()


async def test_verify_lists_non_blob_plaintext_malformed_and_bad_ref_rows(
    tmp_path: Path,
) -> None:
    first = _store(tmp_path, master={"k1": K1}, key_id="k1")
    command = first.ctx.document.command(DOC_SPEC)
    alice = await command.create(ThingCreate(login="alice"))
    bob = await command.create(ThingCreate(login="bob"))
    carol = await command.create(ThingCreate(login="carol"))
    dave = await command.create(ThingCreate(login="dave"))
    for suffix in ("a", "b", "c", "d"):
        await first.ctx.counter(COUNTER_SPEC).incr(by=1, suffix=suffix)

    cipher = _cipher(first)
    docs = documents_file(first.client, "state")
    counters = counters_file(first.client, "state")
    docs_key = await docs.ready(cipher, first.kms)
    counters_key = await counters.ready(cipher, first.kms)
    refs = {
        "alice": id_ref(docs_key, "things", alice.id),
        "bob": id_ref(docs_key, "things", bob.id),
        "carol": id_ref(docs_key, "things", carol.id),
        "dave": id_ref(docs_key, "things", dave.id),
    }
    counter_refs = {
        suffix: token_ref(counters_key, "lockout", suffix) for suffix in ("a", "b", "c", "d")
    }
    malformed_doc = await cipher.encrypt(
        b"{not json",
        tenant=None,
        aad=docs.aad("doc", "things", str(dave.id)),
    )
    malformed_counter = await cipher.encrypt(
        b"{not json",
        tenant=None,
        aad=counters.aad("counter", "lockout", counter_refs["c"].hex()),
    )
    await first.close()

    with sqlite3.connect(tmp_path / "state.db") as conn:
        conn.execute("UPDATE documents SET blob = 'not a blob' WHERE ref = ?", (refs["alice"],))
        conn.execute("UPDATE documents SET ref = ? WHERE ref = ?", (b"x" * 32, refs["bob"]))
        conn.execute(
            "UPDATE documents SET blob = ? WHERE ref = ?", (b"plaintext row", refs["carol"])
        )
        conn.execute("UPDATE documents SET blob = ? WHERE ref = ?", (malformed_doc, refs["dave"]))
    with sqlite3.connect(tmp_path / "state.counters.db") as conn:
        conn.execute("UPDATE counters SET blob = 'not a blob' WHERE ref = ?", (counter_refs["a"],))
        conn.execute(
            "UPDATE counters SET blob = ? WHERE ref = ?",
            (b"plaintext row", counter_refs["b"]),
        )
        conn.execute(
            "UPDATE counters SET blob = ? WHERE ref = ?",
            (malformed_counter, counter_refs["c"]),
        )

    overlap = _store(tmp_path, master={"k1": K1, "k2": K2}, key_id="k2", previous="k1")
    report = await verify_sqlite_store(overlap.ctx, suites={WHOLE}, key=KeyRef(key_id="k2"))

    assert not report.passed
    assert {"plaintext", "unreadable"} <= set(report.failures)
    assert (
        refs["alice"].hex(),
        "sqlite_row_unreadable",
    ) in [(item.id, item.code) for item in report.unreadable_items]
    assert (
        (b"x" * 32).hex(),
        "sqlite_row_unreadable",
    ) in [(item.id, item.code) for item in report.unreadable_items]
    assert (
        refs["dave"].hex(),
        "sqlite_row_unreadable",
    ) in [(item.id, item.code) for item in report.unreadable_items]
    assert (
        counter_refs["a"].hex(),
        "sqlite_row_unreadable",
    ) in [(item.id, item.code) for item in report.unreadable_items]
    assert (
        counter_refs["c"].hex(),
        "sqlite_row_unreadable",
    ) in [(item.id, item.code) for item in report.unreadable_items]
    plaintext_ids = {item.id for item in report.plaintext_items}
    assert {refs["carol"].hex(), counter_refs["b"].hex()} <= plaintext_ids
    await overlap.close()
