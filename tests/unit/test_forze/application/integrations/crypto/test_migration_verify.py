"""Verify: a surface passes only when every check holds, and fails on each one alone."""

from __future__ import annotations

import base64
import copy
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest

from forze.application.contracts.crypto import (
    PLAINTEXT_REJECTED_CODE,
    FieldEncryption,
    KeyRef,
    StaticKeyDirectory,
)
from forze.application.contracts.document import DocumentSpec, DocumentWriteTypes
from forze.application.contracts.storage.value_objects import UploadedObject
from forze.application.execution import CryptoDepsModule, Deps
from forze.application.integrations.crypto import (
    UnreadableItem,
    reencrypt_documents,
    verify_documents,
    verify_objects,
)
from forze.testing import context_from_deps, context_from_modules
from forze_kms.local import LockableKeyManagement
from forze_mock import MockDepsModule, MockKeyManagement, MockState
from forze_mock.adapters import MockStorageAdapter
from forze_sqlite import SqliteClient, SqliteDepsModule
from tests.support.crypto_migration_conformance import (
    SPEC_NAME,
    WHOLE,
    PersonCreate,
    PersonUpdate,
    mock_documents,
    to_update,
)

# ----------------------- #

OLD = KeyRef(key_id="old")
NEW = KeyRef(key_id="new")


def _crypto(current: KeyRef, previous: KeyRef | None = None) -> Deps:
    return CryptoDepsModule(
        kms=MockKeyManagement(),
        directory=StaticKeyDirectory(current, previous_key_ref=previous),
    )()


async def _migrated(count: int = 4) -> tuple[MockState, Any]:
    """A store written under the old key and swept onto the new one, the old still readable."""

    state = MockState()
    old = mock_documents(state, crypto=_crypto(OLD))

    for n in range(count):
        await old.create(PersonCreate(name=f"p{n}", secret=f"s{n}"))

    people = mock_documents(state, crypto=_crypto(NEW, OLD))
    await reencrypt_documents(people, people, to_update=to_update)

    return state, people


def _rows(state: MockState) -> dict[Any, dict[str, Any]]:
    return state.documents[SPEC_NAME]


async def _old_envelope() -> str:
    state = MockState()
    created = await mock_documents(state, crypto=_crypto(OLD)).create(
        PersonCreate(name="o", secret="old")
    )

    return _rows(state)[created.id]["secret"]


def _first(state: MockState) -> dict[str, Any]:
    return _rows(state)[min(_rows(state))]


# ....................... #


class TestEachCheckAlone:
    async def test_a_migrated_store_passes(self) -> None:
        _, people = await _migrated()

        report = await verify_documents(people, suites={WHOLE}, key=NEW)

        assert report.passed
        assert (report.read, report.new, report.gone, report.off_target) == (4, 0, 0, 0)
        assert report.synthetic

    async def test_one_unreadable_row_fails(self) -> None:
        state, people = await _migrated()
        sealed = base64.b64decode(_first(state)["secret"])
        _first(state)["secret"] = base64.b64encode(sealed[:-1] + bytes([sealed[-1] ^ 1])).decode()

        report = await verify_documents(people, suites={WHOLE}, key=NEW)

        assert report.failures == ("unreadable",)
        assert report.unreadable_items[0].code == "core.crypto.aead_auth_failed"

    async def test_one_plaintext_value_fails_and_is_listed_by_id_and_code(self) -> None:
        state, people = await _migrated()
        _first(state)["secret"] = "legacy plaintext"

        report = await verify_documents(people, suites={WHOLE}, key=NEW)

        assert report.failures == ("plaintext",)
        assert report.plaintext_items == (
            UnreadableItem(id=str(min(_rows(state))), code=PLAINTEXT_REJECTED_CODE),
        )

    async def test_one_value_under_the_old_key_fails(self) -> None:
        state, people = await _migrated()
        _first(state)["secret"] = await _old_envelope()

        report = await verify_documents(people, suites={WHOLE}, key=NEW)

        assert report.failures == ("off_target",)
        assert report.off_target == 1

    async def test_a_value_under_another_suite_fails(self) -> None:
        _, people = await _migrated()

        report = await verify_documents(people, suites={"fzev1/chacha20-poly1305"}, key=NEW)

        assert report.failures == ("off_target",)

    async def test_a_key_version_other_than_the_one_named_fails(self) -> None:
        _, people = await _migrated()

        assert (
            await verify_documents(people, suites={WHOLE}, key=KeyRef(key_id="new", version="v1"))
        ).passed
        assert not (
            await verify_documents(people, suites={WHOLE}, key=KeyRef(key_id="new", version="v2"))
        ).passed

    async def test_a_row_of_the_starting_set_never_read_fails(self) -> None:
        state, people = await _migrated()
        skipped = min(_rows(state))

        class _Skipping:
            def __getattr__(self, name: str) -> Any:
                return getattr(people, name)

            async def find_stream(self, *args: Any, **kwargs: Any) -> AsyncIterator[Any]:
                async for batch in people.find_stream(*args, **kwargs):
                    if rest := [doc for doc in batch if doc.id != skipped]:
                        yield rest

        report = await verify_documents(_Skipping(), suites={WHOLE}, key=NEW)

        assert report.failures == ("unread",)
        assert report.unread == (str(skipped),)

    async def test_rows_inserted_or_deleted_during_the_pass_do_not_fail_it(self) -> None:
        state, people = await _migrated()
        doomed = max(_rows(state))

        class _Busy:
            def __getattr__(self, name: str) -> Any:
                return getattr(people, name)

            async def find_stream(self, *args: Any, **kwargs: Any) -> AsyncIterator[Any]:
                await people.create(PersonCreate(name="late", secret="late"))
                await people.kill(doomed)

                async for batch in people.find_stream(*args, **kwargs):
                    yield batch

        report = await verify_documents(_Busy(), suites={WHOLE}, key=NEW)

        assert report.passed
        assert (report.read, report.new, report.gone) == (4, 1, 1)

    async def test_a_row_that_leaves_the_filter_before_it_is_read_is_unread(self) -> None:
        """It still exists and was never verified: unread, not gone."""

        state, people = await _migrated()
        moved = max(_rows(state))

        class _Moving:
            def __getattr__(self, name: str) -> Any:
                return getattr(people, name)

            async def find_stream(self, *args: Any, **kwargs: Any) -> AsyncIterator[Any]:
                current = await people.get(moved)
                await people.update(moved, current.rev, PersonUpdate(secret="moved"))

                async for batch in people.find_stream(*args, **kwargs):
                    yield batch

        report = await verify_documents(
            _Moving(), suites={WHOLE}, key=NEW, filters={"$values": {"rev": 2}}
        )

        assert report.failures == ("unread",)
        assert (report.gone, report.unread) == (0, (str(moved),))

    async def test_a_surface_with_no_census_hook_fails(self) -> None:
        state = MockState()
        plain = mock_documents(state, encrypted=False)
        await plain.create(PersonCreate(name="p", secret="s"))

        report = await verify_documents(plain, suites={WHOLE}, key=NEW)

        assert report.failures == ("no_census_hook",)

        storage = MockStorageAdapter(state=MockState(), bucket="bucket")
        await storage.upload(UploadedObject(filename="a.txt", data=b"a"))

        objects = await verify_objects(storage, suites={WHOLE}, key=NEW)

        assert objects.failures == ("unobserved", "no_census_hook")

    async def test_an_empty_surface_passes(self) -> None:
        report = await verify_documents(mock_documents(MockState()), suites={WHOLE}, key=NEW)

        assert report.passed and report.read == 0


# ....................... #


class TestSearchableFields:
    """A searchable value carries no suite or key, but verify still finds one left in plaintext."""

    async def _vault(self, *, encrypted: frozenset[str]) -> tuple[MockState, Any, KeyRef]:
        from tests.unit.test_forze_mock.test_document_encryption import (
            _VaultCreate,
            _VaultDoc,
            _VaultRead,
            _VaultUpdate,
        )

        vault = DocumentSpec(
            name="vault",
            read=_VaultRead,
            write=DocumentWriteTypes(
                domain=_VaultDoc, create_cmd=_VaultCreate, update_cmd=_VaultUpdate
            ),
            encryption=FieldEncryption(encrypted=encrypted, searchable=frozenset({"email"})),
        )
        state = MockState()
        ctx = context_from_modules(MockDepsModule(state=state))

        for n in range(3):
            await ctx.document.command(vault).create(
                _VaultCreate(holder=f"h{n}", secret=f"s{n}", email=f"{n}@x.io")
            )

        query = ctx.document.query(vault)
        survey = await verify_documents(query, suites={WHOLE}, key=NEW)
        key = KeyRef(key_id=next(iter(survey.envelopes)).key_id) if survey.envelopes else NEW

        return state, query, key

    async def test_a_spec_with_searchable_fields_only_passes(self) -> None:
        _, query, key = await self._vault(encrypted=frozenset())

        report = await verify_documents(query, suites={WHOLE}, key=key)

        assert (report.read, report.failures, dict(report.envelopes)) == (3, (), {})

    @pytest.mark.parametrize("encrypted", [frozenset(), frozenset({"secret"})])
    async def test_a_plaintext_searchable_value_fails(self, encrypted: frozenset[str]) -> None:
        state, query, key = await self._vault(encrypted=encrypted)
        rows = state.documents["vault"]
        rows[min(rows)]["email"] = "alice@example.com"

        report = await verify_documents(query, suites={WHOLE}, key=key)

        assert (report.failures, report.plaintext) == (("plaintext",), 1)
        assert report.plaintext_items == (
            UnreadableItem(id=str(min(rows)), code=PLAINTEXT_REJECTED_CODE),
        )


class TestRetirement:
    async def test_without_the_old_key_a_migrated_store_passes_and_one_old_value_fails(
        self,
    ) -> None:
        state, _ = await _migrated()
        retired = mock_documents(state, crypto=_crypto(NEW))

        assert (await verify_documents(retired, suites={WHOLE}, key=NEW)).passed

        _first(state)["secret"] = await _old_envelope()
        report = await verify_documents(retired, suites={WHOLE}, key=NEW)

        assert report.failures == ("unreadable",)
        assert report.unreadable_items[0].code == "core.crypto.key_id_unauthorized"

    async def test_a_backup_restored_elsewhere_verifies_only_with_the_keys_it_needs(
        self,
    ) -> None:
        state = MockState()
        old = mock_documents(state, crypto=_crypto(OLD))

        for n in range(3):
            await old.create(PersonCreate(name=f"p{n}", secret=f"s{n}"))

        before = copy.deepcopy(_rows(state))
        people = mock_documents(state, crypto=_crypto(NEW, OLD))
        await reencrypt_documents(people, people, to_update=to_update)
        after = copy.deepcopy(_rows(state))

        def restored(rows: dict[Any, Any], crypto: Deps) -> Any:
            runtime = MockState()
            runtime.documents[SPEC_NAME] = copy.deepcopy(rows)

            return mock_documents(runtime, crypto=crypto)

        early = restored(before, _crypto(NEW))
        assert (await verify_documents(early, suites={WHOLE}, key=NEW)).failures == ("unreadable",)

        early_with_old = restored(before, _crypto(OLD))
        assert (await verify_documents(early_with_old, suites={WHOLE}, key=OLD)).passed

        late = restored(after, _crypto(NEW))
        assert (await verify_documents(late, suites={WHOLE}, key=NEW)).passed


# ....................... #


async def test_a_verify_on_a_real_key_backend_is_not_synthetic() -> None:
    kms = LockableKeyManagement()
    kms.unlock({"k1": bytes(32)})
    crypto = CryptoDepsModule(kms=kms, directory=StaticKeyDirectory(KeyRef(key_id="k1")))()
    people = mock_documents(MockState(), crypto=crypto)
    await people.create(PersonCreate(name="p", secret="s"))

    report = await verify_documents(people, suites={WHOLE}, key=KeyRef(key_id="k1"))

    assert report.passed
    assert not report.synthetic


def _sqlite(tmp_path: Path) -> tuple[SqliteClient, Any]:
    """A sealed SQLite file, and the context over it under a current and a previous key."""

    kms = LockableKeyManagement()
    kms.unlock({"k1": bytes(32), "k2": bytes(range(32))})
    client = SqliteClient(directory=tmp_path)

    def ctx(current: str, previous: str | None = None) -> Any:
        return context_from_deps(
            CryptoDepsModule(
                kms=kms,
                directory=StaticKeyDirectory(
                    KeyRef(key_id=current),
                    previous_key_ref=None if previous is None else KeyRef(key_id=previous),
                ),
            )(),
            SqliteDepsModule(client=client, documents=frozenset({"things"}))(),
        )

    return client, ctx


async def test_a_sealed_sqlite_spec_holding_one_row_under_the_old_key_fails(
    tmp_path: Path,
) -> None:
    from tests.unit.test_forze_sqlite.test_sqlite_documents import ThingCreate, ThingUpdate, _spec

    client, ctx = _sqlite(tmp_path)
    first = ctx("k1")

    for login in ("a", "b"):
        await first.document.command(_spec()).create(ThingCreate(login=login))

    second = ctx("k2", "k1")
    query = second.document.query(_spec())
    command = second.document.command(_spec())
    a, b = sorted((await query.find_many()).hits, key=lambda d: d.login)
    await command.update(a.id, a.rev, ThingUpdate(login="a2"))  # a real change re-seals the row
    target = KeyRef(key_id="k2")

    verified = await verify_documents(query, suites={WHOLE}, key=target)

    assert verified.failures == ("off_target",)
    assert verified.off_target == 1

    # This store has no document re-encryption: an unchanged update writes nothing, the sweep
    # counts it so, and verify says so.
    report = await reencrypt_documents(
        query, command, to_update=lambda d: ThingUpdate(login=d.login)
    )

    assert (report.unchanged, report.rewritten) == (2, 0)

    assert (await verify_documents(query, suites={WHOLE}, key=target)).off_target == 1

    await command.update(b.id, b.rev, ThingUpdate(login="b2"))

    assert (await verify_documents(query, suites={WHOLE}, key=target)).passed
    await client.close()


async def test_a_sealed_sqlite_census_counts_only_the_rows_each_read_returns(
    tmp_path: Path,
) -> None:
    """Every read but one by id opens every row of a sealed SQLite spec: the census still
    counts each row once, and only when a read returns it."""

    from tests.unit.test_forze_sqlite.test_sqlite_documents import ThingCreate, _spec

    client, ctx = _sqlite(tmp_path)

    for n in range(25):
        await ctx("k1").document.command(_spec()).create(ThingCreate(login=f"u{n:02}"))

    await ctx("k2").document.command(_spec()).create(ThingCreate(login="z"))
    query = ctx("k2", "k1").document.query(_spec())
    old = KeyRef(key_id="k1")

    paged = await verify_documents(query, suites={WHOLE}, key=old, chunk_size=10)

    assert (paged.read, sum(paged.envelopes.values()), paged.off_target) == (26, 26, 1)

    filtered = await verify_documents(
        query, suites={WHOLE}, key=old, filters={"$values": {"login": "u00"}}
    )

    assert (filtered.read, sum(filtered.envelopes.values())) == (1, 1)
    assert filtered.passed
    await client.close()


@pytest.mark.parametrize("suites", [set(), {"fzec1/aes-256-gcm"}])
async def test_a_suite_set_without_the_whole_value_suite_fails_field_envelopes(
    suites: set[str],
) -> None:
    _, people = await _migrated(1)

    assert (await verify_documents(people, suites=suites, key=NEW)).failures == ("off_target",)  # type: ignore[arg-type]
