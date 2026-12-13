"""The envelope census: what each read counts, at each decoder hook, and only while bound."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import attrs
import pytest
from pydantic import BaseModel

from forze.application.contracts.crypto import (
    AesGcmAead,
    DataKey,
    KeyRef,
    StaticKeyDirectory,
)
from forze.application.contracts.series import SeriesSpec
from forze.application.contracts.storage import StorageSpec
from forze.application.contracts.storage.value_objects import UploadedObject
from forze.application.execution import CryptoDepsModule
from forze.application.execution.series import series_engine
from forze.application.integrations.crypto import (
    CensusEntry,
    DeterministicFieldCipher,
    EncryptingModelCodec,
    EnvelopeCensus,
    Keyring,
    current_census,
    observe_envelopes,
)
from forze.application.integrations.crypto.census import decode_cursor_page
from forze.base.crypto import v1_suite
from forze.base.serialization import default_model_codec
from forze.testing import context_from_modules
from forze_kms.local import LockableKeyManagement
from forze_localfs import LocalFsClient, LocalFsDepsModule, LocalFsStorageConfig
from forze_mock import MockDepsModule, MockDeterministicFieldCipher, MockKeyManagement
from forze_mock.adapters.series import MockSeriesRows
from forze_mock.state import MockState
from tests.support.sqlite_store import sqlite_store

# ----------------------- #

WHOLE = v1_suite("AES-256-GCM", chunked=False).id
CHUNKED = v1_suite("AES-256-GCM", chunked=True).id


class _AsyncOnlyKms:
    """A key backend with no synchronous surface, as every real one: the codec's decrypt
    pre-pass then runs in the gateway, once per batch."""

    def __init__(self) -> None:
        self._inner = MockKeyManagement()

    async def generate_data_key(self, key_ref: KeyRef) -> DataKey:
        return await self._inner.generate_data_key(key_ref)

    async def unwrap_data_key(self, *, wrapped: bytes, key_ref: KeyRef) -> bytes:
        return await self._inner.unwrap_data_key(wrapped=wrapped, key_ref=key_ref)


class _Row(BaseModel):
    email: str | None = None
    note: str | None = None


def _codec(kms: Any) -> EncryptingModelCodec[_Row]:
    return EncryptingModelCodec(
        inner=default_model_codec(_Row),
        cipher=Keyring(
            kms=kms, aead=AesGcmAead(), directory=StaticKeyDirectory(KeyRef(key_id="cmk"))
        ),
        fields=frozenset({"email"}),
        tenant_provider=lambda: None,
        label="people",
    )


async def _rows(codec: EncryptingModelCodec[_Row]) -> list[dict[str, Any]]:
    await codec.prepare_encrypt()

    return [
        codec.encrypt_mapping({"email": "a@x"}),
        codec.encrypt_mapping({"email": "b@x"}),
        {"email": "legacy plaintext"},
        {"email": None},
    ]


ENTRY = CensusEntry(surface="people", suite=WHOLE, key_id="cmk", key_version="v1")


# ....................... #


class TestTheScope:
    def test_nothing_is_bound_outside_a_block(self) -> None:
        assert current_census() is None

        with observe_envelopes() as census:
            assert current_census() is census

        assert current_census() is None

    def test_an_inner_block_collects_alone_until_merged(self) -> None:
        with observe_envelopes() as outer:
            with observe_envelopes() as inner:
                inner.plaintext["s"] += 1

            assert outer.observed == 0
            outer.merge(inner)

        assert outer.observed == 1

    async def test_a_task_started_inside_the_block_counts_nothing_after_it(self) -> None:
        """A task keeps the context it was started in; once the block has exited, its census
        is closed and the task's reads reach none."""

        late = asyncio.Event()
        seen: list[EnvelopeCensus | None] = []

        async def read(gate: asyncio.Event | None) -> None:
            if gate is not None:
                await gate.wait()

            seen.append(current_census())

        with observe_envelopes() as census:
            await asyncio.create_task(read(None))
            task = asyncio.create_task(read(late))
            await asyncio.sleep(0)

        late.set()
        await task

        assert seen == [census, None]

    def test_a_closed_census_changes_no_more_and_still_merges_into_an_open_one(self) -> None:
        with observe_envelopes() as closed:
            closed.plaintext["s"] += 1

        other = EnvelopeCensus()
        other.plaintext["t"] += 1
        closed.reader("t", MockKeyManagement())
        closed.fields("t", (), ["plain"])
        closed.blob("t", b"plain")
        closed.merge(other)

        assert (closed.plaintext, closed.surfaces, closed.synthetic) == ({"s": 1}, set(), False)

        live = EnvelopeCensus()
        live.merge(closed)

        assert live.plaintext == {"s": 1}

    def test_a_value_whose_header_does_not_parse_is_not_counted(self) -> None:
        with observe_envelopes() as census:
            census.blob("s", b"FZEv\x01")  # magic, then nothing
            census.blob("s", b"FZEc\x01")
            census.blob("s", b"plain")

        assert not census.envelopes
        assert census.plaintext == {"s": 1}

    @pytest.mark.parametrize(
        ("cursor", "counted"),
        [({"limit": 2}, [0, 1]), ({"limit": 2, "before": "t"}, [1, 2])],
        ids=["after", "before"],
    )
    async def test_a_cursor_page_counts_only_the_rows_it_returns(
        self, cursor: dict[str, Any], counted: list[int]
    ) -> None:
        seen: list[int] = []

        async def decode(rows: Any) -> list[int]:
            if current_census() is not None:
                seen.extend(row["n"] for row in rows)

            return [row["n"] for row in rows]

        with observe_envelopes():
            page = await decode_cursor_page([{"n": 0}, {"n": 1}, {"n": 2}], cursor, decode)

        assert (page, seen) == ([0, 1, 2], counted)


# ....................... #


class TestTheFieldCodec:
    async def test_counts_each_batch_once_in_the_async_pre_pass(self) -> None:
        codec = _codec(_AsyncOnlyKms())
        rows = await _rows(codec)

        with observe_envelopes() as census:
            await codec.prepare_decrypt(rows)
            decoded = codec.decode_mapping_many(rows)

        assert [row.email for row in decoded] == ["a@x", "b@x", "legacy plaintext", None]
        assert census.envelopes == {ENTRY: 2}
        assert census.plaintext == {"people": 1}
        assert census.surfaces == {"people"}
        assert not census.synthetic

    async def test_a_sync_pre_pass_codec_counts_each_row_as_it_decodes(self) -> None:
        codec = _codec(MockKeyManagement())
        rows = await _rows(codec)

        with observe_envelopes() as census:
            await codec.prepare_decrypt(rows)  # a gateway's pre-pass: counted by the decode
            codec.decode_mapping_many(rows)

        assert census.envelopes == {ENTRY: 2}
        assert census.plaintext == {"people": 1}
        assert census.synthetic

    @pytest.mark.parametrize("kms", [_AsyncOnlyKms, MockKeyManagement])
    async def test_a_plaintext_value_is_kept_with_its_row_id(self, kms: Any) -> None:
        """Per batch or per row, the pre-pass names each row holding plaintext."""

        codec = _codec(kms())
        rows = [{"id": str(n), **row} for n, row in enumerate(await _rows(codec))]

        with observe_envelopes() as census:
            await codec.prepare_decrypt(rows)
            codec.decode_mapping_many(rows)

        assert census.plaintext == {"people": 1}
        assert census.plaintext_ids == {("people", "2")}

    async def test_a_sync_pre_pass_codec_decodes_inline_while_bound(self) -> None:
        codec = _codec(MockKeyManagement())
        rows = await _rows(codec)

        assert codec.freeze_for_decrypt(rows) is not None

        with observe_envelopes():
            assert codec.freeze_for_decrypt(rows) is None

    @pytest.mark.parametrize("kms", [_AsyncOnlyKms, MockKeyManagement])
    @pytest.mark.parametrize("fields", [frozenset(), frozenset({"note"})])
    async def test_a_searchable_field_counts_its_plaintext_and_no_envelope(
        self, kms: Any, fields: frozenset[str]
    ) -> None:
        """A searchable value names no suite or key: only a value its decode takes as legacy
        plaintext is counted, on a codec with randomized fields or none."""

        codec = EncryptingModelCodec(
            inner=default_model_codec(_Row),
            cipher=Keyring(
                kms=kms(), aead=AesGcmAead(), directory=StaticKeyDirectory(KeyRef(key_id="cmk"))
            ),
            fields=fields,
            searchable_fields=frozenset({"email"}),
            deterministic=DeterministicFieldCipher(root=b"census-deterministic-root-secret"),
            tenant_provider=lambda: None,
            label="people",
        )
        await codec.prepare_encrypt()
        rows = [
            {"id": "0", **codec.encrypt_mapping({"email": "a@x"})},
            {"id": "1", "email": "legacy plaintext"},  # not base64
            {"id": "2", "email": "abcd"},  # base64, shorter than any ciphertext
            {"id": "3", "email": None},
        ]

        with observe_envelopes() as census:
            await codec.prepare_decrypt(rows)
            decoded = codec.decode_mapping_many(rows)

        assert [row.email for row in decoded] == ["a@x", "legacy plaintext", "abcd", None]
        assert not census.envelopes
        assert census.plaintext == {"people": 2}
        assert census.plaintext_ids == {("people", "1"), ("people", "2")}
        assert census.surfaces == {"people"}

    @pytest.mark.parametrize("fields", [frozenset(), frozenset({"note"})])
    async def test_a_test_double_searchable_cipher_marks_the_census_synthetic(
        self, fields: frozenset[str]
    ) -> None:
        """A real key backend with the mock's deterministic cipher: the searchable values
        open under a published root, so the census is synthetic."""

        codec = EncryptingModelCodec(
            inner=default_model_codec(_Row),
            cipher=Keyring(
                kms=_AsyncOnlyKms(),
                aead=AesGcmAead(),
                directory=StaticKeyDirectory(KeyRef(key_id="cmk")),
            ),
            fields=fields,
            searchable_fields=frozenset({"email"}),
            deterministic=MockDeterministicFieldCipher(),
            tenant_provider=lambda: None,
            label="people",
        )
        await codec.prepare_encrypt()
        rows = [codec.encrypt_mapping({"email": "a@x", "note": "n"})]

        with observe_envelopes() as census:
            await codec.prepare_decrypt(rows)
            codec.decode_mapping_many(rows)

        assert census.synthetic

    async def test_an_unbound_read_counts_nothing_and_decodes_as_before(self) -> None:
        codec = _codec(_AsyncOnlyKms())
        rows = await _rows(codec)

        await codec.prepare_decrypt(rows)

        assert codec.decode_mapping_many(rows)[0].email == "a@x"
        assert current_census() is None


# ....................... #


async def _one(data: bytes) -> AsyncIterator[bytes]:
    yield data


async def test_the_storage_adapter_counts_each_whole_object_read(tmp_path: Path) -> None:
    client = LocalFsClient(root=tmp_path)
    await client.create_bucket("files")
    crypto = CryptoDepsModule(
        kms=MockKeyManagement(), directory=StaticKeyDirectory(KeyRef(key_id="cmk"))
    )

    def ports(encrypt: bool) -> tuple[Any, Any]:
        ctx = context_from_modules(
            crypto,
            LocalFsDepsModule(
                client=client,
                storages={"files": LocalFsStorageConfig(bucket="files", encrypt=encrypt)},
            ),
        )
        spec = StorageSpec(name="files")

        return ctx.storage.query(spec), ctx.storage.command(spec)

    query, command = ports(True)
    _, plain = ports(False)
    whole = await command.upload(UploadedObject(filename="w.txt", data=b"whole"))
    streamed = await command.upload_stream(_one(b"streamed"), filename="s.txt")
    legacy = await plain.upload(UploadedObject(filename="p.txt", data=b"plain"))

    with observe_envelopes() as census:
        for stored in (whole, streamed, legacy):
            await query.download(stored.key)
            async for _ in (await query.download_stream(stored.key)).chunks:
                pass

    assert census.envelopes == {
        CensusEntry(surface="files", suite=WHOLE, key_id="cmk", key_version="v1"): 2,
        CensusEntry(surface="files", suite=CHUNKED, key_id="cmk", key_version="v1"): 2,
    }
    assert census.plaintext == {"files": 2}
    assert census.synthetic


async def test_a_series_sweep_counts_every_row_it_opens() -> None:
    state = MockState()
    kms = LockableKeyManagement()
    kms.unlock({"k1": bytes(32)})
    ctx = context_from_modules(
        MockDepsModule(state=state),
        CryptoDepsModule(kms=kms, directory=StaticKeyDirectory(KeyRef(key_id="k1"))),
    )
    series = series_engine(
        ctx, SeriesSpec(name="load"), MockSeriesRows(state_store=state, name="load")
    )
    start = datetime(2026, 11, 1, tzinfo=UTC)

    for second in range(3):
        await series.append(start.replace(second=second), {"a": 1.0})

    with observe_envelopes() as census:
        report = await series.reencrypt()

    # Three rounds and the canary, each one envelope under the store's key.
    assert report.rewritten == 4
    assert census.envelopes == {
        CensusEntry(surface="load", suite=WHOLE, key_id="k1", key_version="v1"): 4
    }
    assert not census.plaintext
    assert not census.synthetic


async def test_a_second_series_sweep_does_not_see_a_row_the_first_quarantined() -> None:
    """A row that does not open is moved aside, and no later pass reads it: the second census is
    clean while the row sits in the quarantine. Only the first report's count shows it."""

    state = MockState()
    kms = LockableKeyManagement()
    kms.unlock({"k1": bytes(32)})
    ctx = context_from_modules(
        MockDepsModule(state=state),
        CryptoDepsModule(kms=kms, directory=StaticKeyDirectory(KeyRef(key_id="k1"))),
    )
    series = series_engine(
        ctx, SeriesSpec(name="load"), MockSeriesRows(state_store=state, name="load")
    )
    start = datetime(2026, 11, 1, tzinfo=UTC)

    for second in range(3):
        await series.append(start.replace(second=second), {"a": 1.0})

    rows = state.series_rows["load"]
    tampered = max(rows)
    rows[tampered] = rows[tampered][:-1] + bytes([rows[tampered][-1] ^ 1])

    first = await series.reencrypt()

    with observe_envelopes() as census:
        second = await series.reencrypt()

    assert (first.quarantined, second.quarantined) == (1, 0)
    assert census.envelopes == {
        CensusEntry(surface="load", suite=WHOLE, key_id="k1", key_version="v1"): 3
    }
    assert not census.plaintext
    assert len(state.series_quarantine["load"]) == 1


async def test_the_sealed_sqlite_gateway_counts_every_row_it_opens(tmp_path: Path) -> None:
    from tests.unit.test_forze_sqlite.test_sqlite_documents import ThingCreate, _spec

    store = sqlite_store(tmp_path, documents=["things"])
    command = store.ctx.document.command(_spec())

    for login in ("a", "b"):
        await command.create(ThingCreate(login=login))

    with observe_envelopes() as census:
        assert len((await store.ctx.document.query(_spec()).find_many()).hits) == 2

    assert census.envelopes == {
        CensusEntry(surface="things", suite=WHOLE, key_id="k1", key_version="v1"): 2
    }
    await store.close()


def _kept(census: EnvelopeCensus) -> list[Any]:
    """Every value reachable from the census's fields, its private ones included."""

    kept: list[Any] = []
    stack = [getattr(census, field.name) for field in attrs.fields(EnvelopeCensus)]

    while stack:
        value = stack.pop()
        kept.append(value)

        if isinstance(value, Mapping):
            stack.extend((*value.keys(), *value.values()))

        elif isinstance(value, (set, frozenset, list, tuple)):
            stack.extend(value)

    return kept


async def test_a_filtered_sealed_sqlite_read_keeps_nothing_of_the_rows_it_does_not_return(
    tmp_path: Path,
) -> None:
    """A read opens the whole spec: the census keeps no stored value, and nothing that grows with
    the rows the read opened but did not return."""

    from tests.unit.test_forze_sqlite.test_sqlite_documents import ThingCreate, _spec

    store = sqlite_store(tmp_path, documents=["things"])
    command = store.ctx.document.command(_spec())

    for n in range(25):
        await command.create(ThingCreate(login=f"u{n:02}"))

    with observe_envelopes() as census:
        found = await store.ctx.document.query(_spec()).find_many({"$values": {"login": "u00"}})

    assert len(found.hits) == 1
    assert census.envelopes == {
        CensusEntry(surface="things", suite=WHOLE, key_id="k1", key_version="v1"): 1
    }
    assert not [value for value in _kept(census) if isinstance(value, bytes)]
    assert len(_kept(census)) < 25
    await store.close()


async def test_concurrent_sealed_sqlite_reads_of_one_row_each_count_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two reads of one row in one scope, each still opening it when the other does, as over a
    remote key backend: each counts the row it returned, and neither counts the other's."""

    from tests.unit.test_forze_sqlite.test_sqlite_documents import ThingCreate, _spec

    decrypt = Keyring.decrypt
    opening: list[None] = []
    both = asyncio.Event()

    async def overlapping(self: Keyring, *args: Any, **kwargs: Any) -> bytes:
        if current_census() is not None:
            opening.append(None)

            if len(opening) == 2:
                both.set()

            await both.wait()

        return await decrypt(self, *args, **kwargs)

    monkeypatch.setattr(Keyring, "decrypt", overlapping)
    store = sqlite_store(tmp_path, documents=["things"])
    created = await store.ctx.document.command(_spec()).create(ThingCreate(login="a"))
    query = store.ctx.document.query(_spec())

    with observe_envelopes() as census:
        await asyncio.gather(*(query.get(created.id, skip_cache=True) for _ in range(2)))

    assert census.envelopes == {
        CensusEntry(surface="things", suite=WHOLE, key_id="k1", key_version="v1"): 2
    }
    await store.close()
