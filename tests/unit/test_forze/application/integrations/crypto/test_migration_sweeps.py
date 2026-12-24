"""Re-encryption sweeps that resume, retry, isolate and read back (mock and sealed SQLite)."""

from __future__ import annotations

import sqlite3
from collections.abc import AsyncIterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import UUID

import pytest

from forze.application.contracts.crypto import DataKeyBudget, KeyRef, StaticKeyDirectory
from forze.application.contracts.storage import StorageSpec
from forze.application.contracts.storage.value_objects import UploadedObject
from forze.application.execution import CryptoDepsModule
from forze.application.integrations.crypto import (
    READBACK_MISMATCH_CODE,
    ReencryptReport,
    UnreadableItem,
    reencrypt_documents,
    reencrypt_objects,
    verify_documents,
    verify_objects,
)
from forze.application.integrations.storage.client import read_precondition_failed
from forze.base.crypto import DEFAULT_CHUNK_SIZE
from forze.base.exceptions import CoreException, ExceptionKind, exc
from forze.testing import context_from_modules
from forze_kms.local import LockableKeyManagement
from forze_localfs import LocalFsClient, LocalFsDepsModule, LocalFsStorageConfig
from forze_mock import MockKeyManagement, MockState
from forze_mock.adapters import MockStorageAdapter
from tests.support.crypto_migration_conformance import (
    CHUNK,
    SPEC_NAME,
    TARGET,
    WHOLE,
    PersonCreate,
    PersonUpdate,
    mock_documents,
    to_update,
)
from tests.support.sqlite_store import sqlite_store

# ----------------------- #


async def _seed(adapter: Any, count: int) -> list[UUID]:
    return sorted(
        [
            (await adapter.create(PersonCreate(name=f"p{n}", secret=f"s{n}"))).id
            for n in range(count)
        ]
    )


def _stored(state: MockState) -> dict[UUID, str]:
    return {pk: row["secret"] for pk, row in state.documents[SPEC_NAME].items()}


class _Killed(Exception):
    """The process dying: not a CoreException, so nothing in the sweep handles it."""


# ....................... #


class TestResuming:
    async def test_a_pass_killed_after_each_batch_resumes_to_the_end(self) -> None:
        state = MockState()
        people = mock_documents(state)
        await _seed(people, 25)
        before = _stored(state)
        stored: list[ReencryptReport] = []

        async def keep_then_die(report: ReencryptReport) -> None:
            stored.append(report)
            raise _Killed

        runs = 0

        while True:
            runs += 1
            after = None if not stored else UUID(stored[-1].last)

            try:
                final = await reencrypt_documents(
                    people,
                    people,
                    to_update=to_update,
                    chunk_size=CHUNK,
                    after=after,
                    on_batch=keep_then_die,
                )

            except _Killed:
                continue

            break

        # Three batches, each in its own run, and a last run that finds nothing left.
        assert runs == 4
        assert [r.rewritten for r in stored] == [10, 10, 5]
        assert final.rewritten == 0
        assert all(_stored(state)[pk] != secret for pk, secret in before.items())

    async def test_a_pass_killed_between_its_writes_and_their_checkpoint_redoes_that_batch(
        self,
    ) -> None:
        state = MockState()
        people = mock_documents(state)
        await _seed(people, 25)
        stored: list[ReencryptReport] = []

        async def keep(report: ReencryptReport) -> None:
            if len(stored) == 1:
                raise _Killed  # the second batch is written, its checkpoint never stored

            stored.append(report)

        with pytest.raises(_Killed):
            await reencrypt_documents(
                people, people, to_update=to_update, chunk_size=CHUNK, on_batch=keep
            )

        resumed = await reencrypt_documents(
            people, people, to_update=to_update, chunk_size=CHUNK, after=UUID(stored[-1].last)
        )

        # The redone batch is counted once, by the run that stored it.
        assert stored[-1].rewritten + resumed.rewritten == 25
        assert resumed.last == str(max(state.documents[SPEC_NAME]))

    async def test_an_object_pass_resumes_past_its_last_key(self) -> None:
        storage = MockStorageAdapter(state=MockState(), bucket="bucket")

        for n in range(5):
            await storage.upload(UploadedObject(filename=f"{n}.txt", data=b"x"))

        stored: list[ReencryptReport] = []

        async def keep(report: ReencryptReport) -> None:
            stored.append(report)

        first = await reencrypt_objects(storage, storage, page_size=2, on_batch=keep)
        resumed = await reencrypt_objects(storage, storage, after_key=stored[1].last)

        assert [r.rewritten for r in stored] == [2, 4, 5]
        assert first.last == stored[-1].last
        assert resumed.rewritten == 1

    async def test_a_kms_outage_stops_the_pass_and_lists_nothing(self) -> None:
        kms = LockableKeyManagement()
        kms.unlock({"k1": bytes(32)})
        crypto = CryptoDepsModule(kms=kms, directory=StaticKeyDirectory(KeyRef(key_id="k1")))()
        people = mock_documents(MockState(), crypto=crypto)
        await _seed(people, 5)
        kms.lock()
        stored: list[ReencryptReport] = []

        async def keep(report: ReencryptReport) -> None:
            stored.append(report)

        with pytest.raises(CoreException) as stopped:
            await reencrypt_documents(
                people, people, to_update=to_update, isolate=True, on_batch=keep
            )

        assert stopped.value.code == "core.crypto.locked"
        assert stored == []

        kms.unlock({"k1": bytes(32)})
        report = await reencrypt_documents(people, people, to_update=to_update)

        assert report.rewritten == 5


# ....................... #


class TestContention:
    async def test_a_racing_write_survives_and_its_row_ends_sealed(self) -> None:
        state = MockState()
        people = mock_documents(state)
        [pk] = await _seed(people, 1)
        raced = False

        class _Racing:
            async def update(self, *args: Any, **kwargs: Any) -> Any:
                nonlocal raced

                if not raced:
                    raced = True
                    current = await people.get(pk)
                    await people.update(pk, current.rev, PersonUpdate(secret="newer"))

                return await people.update(*args, **kwargs)

        report = await reencrypt_documents(
            people, _Racing(), to_update=to_update, max_conflict_retries=1
        )

        assert (report.rewritten, report.contended) == (1, 0)
        assert (await people.get(pk)).secret == "newer"
        assert (await verify_documents(people, suites={WHOLE}, key=TARGET)).passed

    async def test_a_conflict_writes_nothing_once_the_row_leaves_the_filter(self) -> None:
        """The retry re-reads the row through the pass's filter: one that no longer matches is
        skipped, not written outside the selection."""

        people = mock_documents(MockState())
        [pk] = await _seed(people, 1)
        raced = False

        class _Racing:
            async def update(self, *args: Any, **kwargs: Any) -> Any:
                nonlocal raced

                if not raced:
                    raced = True
                    current = await people.get(pk)
                    await people.update(pk, current.rev, PersonUpdate(secret="newer"))

                return await people.update(*args, **kwargs)

        report = await reencrypt_documents(
            people,
            _Racing(),
            to_update=to_update,
            filters={"$values": {"rev": 1}},
            max_conflict_retries=1,
        )

        assert (report.rewritten, report.skipped_missing) == (0, 1)
        assert (await people.get(pk)).rev == 2

    async def test_a_row_still_racing_past_the_budget_is_contended_never_rewritten(self) -> None:
        people = mock_documents(MockState())
        ids = await _seed(people, 3)
        attempts = 0

        class _Racing:
            async def update(self, pk: UUID, *args: Any, **kwargs: Any) -> Any:
                nonlocal attempts

                if pk == ids[1]:
                    attempts += 1
                    current = await people.get(pk)
                    await people.update(pk, current.rev, PersonUpdate(secret=f"app{attempts}"))

                return await people.update(pk, *args, **kwargs)

        report = await reencrypt_documents(
            people, _Racing(), to_update=to_update, max_conflict_retries=2, isolate=True
        )

        assert (report.rewritten, report.contended) == (2, 1)
        assert attempts == 3
        assert (await people.get(ids[1])).secret == "app3"

        with pytest.raises(CoreException) as stopped:
            await reencrypt_documents(people, _Racing(), to_update=to_update)

        assert stopped.value.code == "revision_mismatch"

    async def test_an_object_replaced_twice_mid_rewrite_is_contended(self) -> None:
        storage = MockStorageAdapter(state=MockState(), bucket="bucket")
        victim = await storage.upload(UploadedObject(filename="v.txt", data=b"old"))
        await storage.upload(UploadedObject(filename="k.txt", data=b"kept"))

        races = 0

        class _Racing:
            async def overwrite_stream(self, key: str, chunks: Any, **kwargs: Any) -> Any:
                nonlocal races

                if key == victim.key:
                    races += 1
                    await storage.overwrite_stream(key, _one(f"concurrent {races}".encode()))

                return await storage.overwrite_stream(key, chunks, **kwargs)

        report = await reencrypt_objects(storage, _Racing(), isolate=True)

        assert (report.rewritten, report.contended) == (1, 1)
        assert (await storage.download(victim.key)).data == b"concurrent 2"


async def _one(data: bytes) -> AsyncIterator[bytes]:
    yield data


# ....................... #


class TestReadBack:
    async def test_a_healthy_pass_reads_every_row_back_unchanged(self) -> None:
        people = mock_documents(MockState())
        await _seed(people, 12)

        report = await reencrypt_documents(
            people, people, to_update=to_update, chunk_size=CHUNK, read_back=True
        )

        assert (report.rewritten, report.superseded) == (12, 0)

    async def test_a_write_path_that_changes_a_value_stops_the_pass_at_that_batch(self) -> None:
        people = mock_documents(MockState())
        ids = await _seed(people, 25)
        stored: list[ReencryptReport] = []

        class _Sabotaged:
            async def update(self, pk: UUID, rev: int, dto: Any, **kwargs: Any) -> Any:
                if pk == ids[14]:
                    dto = PersonUpdate(secret="tampered")

                return await people.update(pk, rev, dto, **kwargs)

        async def keep(report: ReencryptReport) -> None:
            stored.append(report)

        with pytest.raises(CoreException) as stopped:
            await reencrypt_documents(
                people,
                _Sabotaged(),
                to_update=to_update,
                chunk_size=CHUNK,
                read_back=True,
                on_batch=keep,
            )

        assert stopped.value.code == READBACK_MISMATCH_CODE
        assert stopped.value.details == {"item": str(ids[14])}
        assert [r.last for r in stored] == [str(ids[9])]

    async def test_a_write_landing_before_the_read_back_supersedes_the_check(self) -> None:
        people = mock_documents(MockState())
        ids = await _seed(people, 3)

        class _Followed:
            async def update(self, pk: UUID, *args: Any, **kwargs: Any) -> Any:
                written = await people.update(pk, *args, **kwargs)

                if pk == ids[0]:
                    await people.update(pk, written.rev, PersonUpdate(secret="later"))

                return written

        report = await reencrypt_documents(people, _Followed(), to_update=to_update, read_back=True)

        assert (report.rewritten, report.superseded) == (2, 1)
        assert (await people.get(ids[0])).secret == "later"

    async def test_an_object_whose_head_changes_stops_the_pass(self) -> None:
        storage = MockStorageAdapter(state=MockState(), bucket="bucket")
        await storage.upload(UploadedObject(filename="a.txt", data=b"a"))

        class _Retyped:
            async def overwrite_stream(self, key: str, chunks: Any, **kwargs: Any) -> Any:
                return await storage.overwrite_stream(
                    key, chunks, **{**kwargs, "content_type": "application/x-other"}
                )

        with pytest.raises(CoreException) as stopped:
            await reencrypt_objects(storage, _Retyped(), read_back=True)

        assert stopped.value.code == READBACK_MISMATCH_CODE

        report = await reencrypt_objects(storage, storage, read_back=True)

        assert (report.rewritten, report.superseded) == (1, 0)

    async def test_an_object_deleted_before_the_read_back_is_superseded(self) -> None:
        storage = MockStorageAdapter(state=MockState(), bucket="bucket")
        stored = await storage.upload(UploadedObject(filename="a.txt", data=b"a"))

        class _Deleting:
            async def overwrite_stream(self, key: str, chunks: Any, **kwargs: Any) -> Any:
                written = await storage.overwrite_stream(key, chunks, **kwargs)
                await storage.delete(stored.key)

                return written

        report = await reencrypt_objects(storage, _Deleting(), read_back=True)

        assert (report.rewritten, report.superseded) == (0, 1)


# ....................... #


async def test_a_sealed_sqlite_spec_with_a_damaged_row_stops_with_one_unnamed_item(
    tmp_path: Path,
) -> None:
    from tests.unit.test_forze_sqlite.test_sqlite_documents import ThingCreate, ThingUpdate, _spec

    first = sqlite_store(tmp_path, documents=["things"])

    for login in ("a", "b"):
        await first.ctx.document.command(_spec()).create(ThingCreate(login=login))

    await first.close()

    with sqlite3.connect(tmp_path / "state.db") as conn:
        conn.execute(
            "UPDATE documents SET blob = X'00' WHERE ref = (SELECT max(ref) FROM documents)"
        )

    conn.close()
    store = sqlite_store(tmp_path, documents=["things"])
    query = store.ctx.document.query(_spec())

    report = await reencrypt_documents(
        query,
        store.ctx.document.command(_spec()),
        to_update=lambda d: ThingUpdate(login=d.login),
        isolate=True,
    )

    assert report.unreadable_items == (UnreadableItem(id=None, code="sqlite_row_unreadable"),)
    assert (report.rewritten, report.last) == (0, None)

    verified = await verify_documents(query, suites={WHOLE}, key=KeyRef(key_id="k1"))

    assert verified.failures == ("unreadable",)
    await store.close()


# ....................... #


_TAMPERED = "core.crypto.aead_auth_failed"


def _unreadable() -> CoreException:
    return exc.validation("Envelope authentication failed", code=_TAMPERED)


def _outage() -> CoreException:
    return exc.infrastructure("Backend unavailable")


class _Wrapped:
    """*inner* with some of its methods replaced."""

    def __init__(self, inner: Any, **overrides: Any) -> None:
        self._inner = inner
        self._overrides = overrides

    def __getattr__(self, name: str) -> Any:
        return self._overrides.get(name) or getattr(self._inner, name)


class TestWhatAnItemReReadFinds:
    async def _isolating(self, get: Any) -> ReencryptReport:
        people = mock_documents(MockState())
        ids = await _seed(people, 3)
        failed = False

        async def find_stream(*args: Any, **kwargs: Any) -> AsyncIterator[Any]:
            nonlocal failed

            if not failed:
                failed = True
                raise _unreadable()

            async for batch in people.find_stream(*args, **kwargs):
                yield batch

        async def get_one(pk: UUID, **kwargs: Any) -> Any:
            return await get(people, ids, pk, **kwargs)

        query = _Wrapped(people, find_stream=find_stream, get=get_one)

        return await reencrypt_documents(query, people, to_update=to_update, isolate=True)

    async def test_a_row_deleted_before_its_re_read_is_skipped(self) -> None:
        async def get(people: Any, ids: list[UUID], pk: UUID, **kwargs: Any) -> Any:
            if pk == ids[1]:
                raise exc.not_found("Gone")

            return await people.get(pk, **kwargs)

        report = await self._isolating(get)

        assert (report.rewritten, report.skipped_missing, report.unreadable) == (2, 1, 0)

    async def test_a_row_that_left_the_filter_before_its_re_read_is_skipped(self) -> None:
        people = mock_documents(MockState())
        ids = await _seed(people, 3)
        failed = moved = False

        async def find_stream(*args: Any, **kwargs: Any) -> AsyncIterator[Any]:
            nonlocal failed

            if not failed:
                failed = True
                raise _unreadable()

            async for batch in people.find_stream(*args, **kwargs):
                yield batch

        async def project_stream(*args: Any, **kwargs: Any) -> AsyncIterator[Any]:
            nonlocal moved

            async for rows in people.project_stream(*args, **kwargs):
                if not moved:
                    moved = True
                    current = await people.get(ids[1])
                    await people.update(ids[1], current.rev, PersonUpdate(secret="moved"))

                yield rows

        query = _Wrapped(people, find_stream=find_stream, project_stream=project_stream)
        report = await reencrypt_documents(
            query, people, to_update=to_update, filters={"$values": {"rev": 1}}, isolate=True
        )

        assert (report.rewritten, report.skipped_missing) == (2, 1)
        assert (await people.get(ids[1])).rev == 2

    async def test_a_service_failure_on_a_re_read_stops_the_pass(self) -> None:
        async def get(people: Any, ids: list[UUID], pk: UUID, **kwargs: Any) -> Any:
            raise _outage()

        with pytest.raises(CoreException) as stopped:
            await self._isolating(get)

        assert stopped.value.kind is ExceptionKind.INFRASTRUCTURE

    async def test_an_id_listing_that_fails_on_a_service_stops_the_pass(self) -> None:
        people = mock_documents(MockState())
        await _seed(people, 2)

        async def project_stream(*args: Any, **kwargs: Any) -> AsyncIterator[Any]:
            raise _outage()
            yield

        async def find_stream(*args: Any, **kwargs: Any) -> AsyncIterator[Any]:
            raise _unreadable()
            yield

        query = _Wrapped(people, find_stream=find_stream, project_stream=project_stream)

        with pytest.raises(CoreException) as stopped:
            await reencrypt_documents(query, people, to_update=to_update, isolate=True)

        assert stopped.value.kind is ExceptionKind.INFRASTRUCTURE

        with pytest.raises(CoreException) as refused:
            await verify_documents(query, suites={WHOLE}, key=TARGET)

        assert refused.value.kind is ExceptionKind.INFRASTRUCTURE


class TestWhatAConflictReReadFinds:
    async def _conflicting(self, after_conflict: Any) -> ReencryptReport:
        people = mock_documents(MockState())
        ids = await _seed(people, 2)
        conflicted = False

        async def update(pk: UUID, *args: Any, **kwargs: Any) -> Any:
            nonlocal conflicted

            if pk == ids[0] and not conflicted:
                conflicted = True
                raise exc.precondition("Revision mismatch", code="revision_mismatch")

            return await people.update(pk, *args, **kwargs)

        async def get(pk: UUID, **kwargs: Any) -> Any:
            if conflicted and pk == ids[0]:
                raise after_conflict()

            return await people.get(pk, **kwargs)

        return await reencrypt_documents(
            _Wrapped(people, get=get),
            _Wrapped(people, update=update),
            to_update=to_update,
            max_conflict_retries=1,
            isolate=True,
        )

    async def test_a_row_deleted_since_is_skipped(self) -> None:
        report = await self._conflicting(lambda: exc.not_found("Gone"))

        assert (report.rewritten, report.skipped_missing) == (1, 1)

    async def test_a_row_that_no_longer_opens_is_listed(self) -> None:
        report = await self._conflicting(_unreadable)

        assert report.rewritten == 1
        assert [item.code for item in report.unreadable_items] == [_TAMPERED]

    async def test_a_service_failure_stops_the_pass(self) -> None:
        with pytest.raises(CoreException):
            await self._conflicting(_outage)


async def test_a_row_deleted_before_its_read_back_is_superseded() -> None:
    people = mock_documents(MockState())
    [pk] = await _seed(people, 1)

    async def update(*args: Any, **kwargs: Any) -> Any:
        written = await people.update(*args, **kwargs)
        await people.kill(pk)

        return written

    report = await reencrypt_documents(
        people, _Wrapped(people, update=update), to_update=to_update, read_back=True
    )

    assert (report.rewritten, report.superseded) == (0, 1)


async def test_an_object_verify_counts_a_deleted_object_gone_and_stops_on_a_service() -> None:
    storage = MockStorageAdapter(state=MockState(), bucket="bucket")
    await storage.upload(UploadedObject(filename="a.txt", data=b"a"))
    doomed = await storage.upload(UploadedObject(filename="b.txt", data=b"b"))

    async def download_stream(key: str, **kwargs: Any) -> Any:
        if key == doomed.key:
            await storage.delete(key)

        return await storage.download_stream(key, **kwargs)

    report = await verify_objects(
        _Wrapped(storage, download_stream=download_stream), suites={WHOLE}, key=TARGET
    )

    assert (report.read, report.gone) == (1, 1)

    async def failing(key: str, **kwargs: Any) -> Any:
        raise _outage()

    with pytest.raises(CoreException):
        await verify_objects(_Wrapped(storage, download_stream=failing), suites={WHOLE}, key=TARGET)


async def test_an_object_verify_reads_a_key_the_listing_repeats_once() -> None:
    storage = MockStorageAdapter(state=MockState(), bucket="bucket")
    await storage.upload(UploadedObject(filename="a.txt", data=b"a"))
    await storage.upload(UploadedObject(filename="b.txt", data=b"b"))
    pages = 0

    async def list_(*args: Any, **kwargs: Any) -> Any:
        nonlocal pages
        page = await storage.list(*args, **kwargs)
        pages += 1

        if pages == 1:
            # Stored ahead of the first page's key, it pushes that key onto the next page.
            await storage.upload(UploadedObject(filename="c.txt", data=b"c", prefix="0"))

        return page

    report = await verify_objects(
        _Wrapped(storage, list=list_), suites={WHOLE}, key=TARGET, page_size=1
    )

    assert report.read == 2


# ....................... #


class TestAnObjectReplacedWhileRead:
    """A replace landing between an object's ranged reads fails the read; nothing else does."""

    async def _store(self) -> tuple[MockStorageAdapter, str]:
        storage = MockStorageAdapter(state=MockState(), bucket="bucket")
        await storage.upload(UploadedObject(filename="a.txt", data=b"a"))
        churning = await storage.upload(UploadedObject(filename="b.txt", data=b"b"))

        return storage, churning.key

    def _replacing(self, storage: MockStorageAdapter, key: str, times: int) -> _Wrapped:
        """*storage*, whose stream of *key* fails as replaced mid-read on its first *times*."""

        reads = 0

        async def download_stream(name: str, **kwargs: Any) -> Any:
            nonlocal reads
            streamed = await storage.download_stream(name, **kwargs)

            if name != key or reads == times:
                return streamed

            reads += 1

            async def chunks() -> AsyncIterator[bytes]:
                async for chunk in streamed.chunks:
                    yield chunk

                raise read_precondition_failed(name)

            return SimpleNamespace(chunks=chunks(), content_type=streamed.content_type)

        return _Wrapped(storage, download_stream=download_stream)

    async def test_verify_reads_it_again_from_a_fresh_head(self) -> None:
        storage, key = await self._store()

        report = await verify_objects(self._replacing(storage, key, 1), suites={WHOLE}, key=TARGET)

        assert (report.read, report.unread) == (2, ())

    async def test_verify_lists_it_unread_when_it_is_replaced_again_and_goes_on(self) -> None:
        storage, key = await self._store()

        report = await verify_objects(self._replacing(storage, key, 2), suites={WHOLE}, key=TARGET)

        assert (report.read, report.unread) == (1, (key,))
        assert "unread" in report.failures

    async def test_a_sweep_retries_it_like_a_replace_before_its_write(self) -> None:
        storage, key = await self._store()

        report = await reencrypt_objects(self._replacing(storage, key, 1), storage)

        assert (report.rewritten, report.contended) == (2, 0)

        contended = await reencrypt_objects(self._replacing(storage, key, 2), storage, isolate=True)

        assert (contended.rewritten, contended.contended) == (1, 1)


# ....................... #


@pytest.mark.parametrize("surface", ["documents", "objects"])
async def test_a_negative_retry_budget_is_refused_before_anything_is_read(surface: str) -> None:
    """A budget below zero is never reached, so a conflict would retry for ever."""

    with pytest.raises(CoreException) as refused:
        if surface == "documents":
            people = mock_documents(MockState())
            await reencrypt_documents(people, people, to_update=to_update, max_conflict_retries=-1)

        else:
            storage = MockStorageAdapter(state=MockState(), bucket="bucket")
            await storage.upload(UploadedObject(filename="a.txt", data=b"a"))
            await reencrypt_objects(storage, storage, max_conflict_retries=-1)

    assert refused.value.kind is ExceptionKind.CONFIGURATION
    assert refused.value.code == "core.crypto.negative_retry_budget"


async def test_an_object_that_opens_but_cannot_be_sealed_again_stops_the_sweep(
    tmp_path: Path,
) -> None:
    """Only an object that does not open is set aside: one the write refuses (here, longer than
    one data key may seal) stops the pass, even when the sweep isolates."""

    client = LocalFsClient(root=tmp_path)
    await client.create_bucket("files")

    def ports(budget: DataKeyBudget | None) -> tuple[Any, Any]:
        ctx = context_from_modules(
            CryptoDepsModule(
                kms=MockKeyManagement(),
                directory=StaticKeyDirectory(KeyRef(key_id="cmk")),
                budget=budget,
            ),
            LocalFsDepsModule(
                client=client,
                storages={"files": LocalFsStorageConfig(bucket="files", encrypt=True)},
            ),
        )
        spec = StorageSpec(name="files")

        return ctx.storage.query(spec), ctx.storage.command(spec)

    _, writer = ports(None)
    await writer.upload_stream(_one(bytes(DEFAULT_CHUNK_SIZE + 1)), filename="two-chunks.bin")
    query, command = ports(DataKeyBudget(stream_max_chunks=1))

    with pytest.raises(CoreException) as stopped:
        await reencrypt_objects(query, command, isolate=True)

    assert stopped.value.code == "core.crypto.value_over_budget"


async def test_a_data_error_from_the_throttled_fresh_read_is_isolated() -> None:
    state = MockState()
    people = mock_documents(state)
    await _seed(people, 3)

    class _ThrottleThenDataError:
        def __init__(self) -> None:
            self.calls = 0

        def __getattr__(self, name: str) -> Any:
            return getattr(people, name)

        def find_stream(self, *args: Any, **kwargs: Any) -> AsyncIterator[Any]:
            async def gen() -> AsyncIterator[Any]:
                self.calls += 1
                if self.calls == 1:
                    raise exc.throttled("rate limited", code="rate_limited")
                if self.calls == 2:
                    raise exc.validation("corrupt row", code="core.crypto.aead_auth_failed")
                async for batch in people.find_stream(*args, **kwargs):
                    yield batch

            return gen()

    async def retry(thunk: Any) -> Any:
        return await thunk()

    report = await verify_documents(
        _ThrottleThenDataError(),
        suites={WHOLE},
        key=TARGET,
        retry_throttled=retry,
    )
    assert report.read == 3
    assert report.unreadable_items == ()
    assert report.passed


async def test_a_non_data_error_from_the_throttled_fresh_read_propagates() -> None:
    state = MockState()
    people = mock_documents(state)
    await _seed(people, 2)

    class _ThrottleThenInfra:
        def __init__(self) -> None:
            self.calls = 0

        def __getattr__(self, name: str) -> Any:
            return getattr(people, name)

        def find_stream(self, *args: Any, **kwargs: Any) -> AsyncIterator[Any]:
            async def gen() -> AsyncIterator[Any]:
                self.calls += 1
                if self.calls == 1:
                    raise exc.throttled("rate limited", code="rate_limited")
                raise exc.infrastructure("backend down")
                yield  # pragma: no cover

            return gen()

    async def retry(thunk: Any) -> Any:
        return await thunk()

    with pytest.raises(CoreException) as caught:
        await verify_documents(
            _ThrottleThenInfra(),
            suites={WHOLE},
            key=TARGET,
            retry_throttled=retry,
        )
    assert caught.value.kind is ExceptionKind.INFRASTRUCTURE
