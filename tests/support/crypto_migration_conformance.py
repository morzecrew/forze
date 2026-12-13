"""Migration conformance: a sweep's failure accounting and verify's census, checked per plane.

A re-encryption pass over real data meets items that do not open. Each must be listed by id and
error code while the pass goes on past it, and a failure of the service under the pass must stop
it with a checkpoint to resume from. Which errors a read raises, and where, is each plane's own,
so the same seeded store runs on every document plane and every object plane.

Every leg wires a field- or object-encrypting route under :data:`KEY_ID`, plus a plain port over
the same rows or bucket: the way each leg writes a tampered value at rest without per-plane code.
"""

from __future__ import annotations

import base64
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any, final
from uuid import UUID

import attrs
import pytest

from forze.application.contracts.crypto import (
    PLAINTEXT_REJECTED_CODE,
    AesGcmAead,
    FieldEncryption,
    KeyRef,
    KeyringDepKey,
    StaticKeyDirectory,
)
from forze.application.contracts.document import DocumentSpec
from forze.application.contracts.storage.value_objects import UploadedObject
from forze.application.execution import CryptoDepsModule, Deps
from forze.application.integrations.crypto import (
    Keyring,
    ReencryptReport,
    UnreadableItem,
    reencrypt_documents,
    reencrypt_objects,
    resolve_document_codecs,
    verify_documents,
    verify_objects,
)
from forze.base.crypto import EncryptedEnvelope, pack_envelope, unpack_envelope, v1_suite
from forze.base.exceptions import CoreException, ExceptionKind
from forze.domain.models import BaseDTO, CreateDocumentCmd, Document, ReadDocument
from forze.testing import context_from_deps
from forze_mock import MockKeyManagement
from forze_mock.adapters import MockDocumentAdapter, MockState

# ----------------------- #

KEY_ID = "migration-cmk"
STRANGER_KEY_ID = "migration-stranger"
"""A key the directory does not name: an envelope under it is refused before any unwrap."""

SPEC_NAME = "migration_people"
"""Also the collection/table name every document leg provisions."""

WHOLE = v1_suite("AES-256-GCM", chunked=False).id
CHUNKED = v1_suite("AES-256-GCM", chunked=True).id
TARGET = KeyRef(key_id=KEY_ID)

CHUNK = 10
"""Batch size: the smallest stream chunk every backend accepts unclamped."""


class Person(Document):
    name: str
    secret: str


class PersonCreate(CreateDocumentCmd):
    name: str
    secret: str


class PersonUpdate(BaseDTO):
    secret: str | None = None


class PersonRead(ReadDocument):
    name: str
    secret: str


def spec(
    *, encrypted: bool = True, history: bool = False
) -> DocumentSpec[PersonRead, Person, PersonCreate, PersonUpdate]:
    """One randomized field; ``encrypted=False`` is the same spec reading and writing it raw,
    and ``history=True`` keeps revision history, so a stale update merges by default."""

    return DocumentSpec(
        name=SPEC_NAME,
        read=PersonRead,
        write={  # type: ignore[arg-type]
            "domain": Person,
            "create_cmd": PersonCreate,
            "update_cmd": PersonUpdate,
        },
        encryption=FieldEncryption(encrypted=frozenset({"secret"})) if encrypted else None,
        history_enabled=history,
    )


def crypto_deps() -> Deps:
    return CryptoDepsModule(
        kms=MockKeyManagement(),
        directory=StaticKeyDirectory(KeyRef(key_id=KEY_ID)),
    )()


def mock_documents(
    state: MockState,
    *,
    encrypted: bool = True,
    crypto: Deps | None = None,
) -> MockDocumentAdapter[Any, Any, Any, Any]:
    """The mock plane over *state*, sealing through *crypto*'s keyring (:func:`crypto_deps`
    by default); ``encrypted=False`` reads and writes the same rows raw."""

    resolved = spec(encrypted=encrypted)
    codecs = (
        resolve_document_codecs(
            resolved.resolved_codecs,
            spec_name=SPEC_NAME,
            encryption=resolved.encryption,
            keyring=context_from_deps(crypto or crypto_deps()).deps.provide(KeyringDepKey),  # type: ignore[arg-type]
            deterministic=None,
            tenant_provider=lambda: None,
            integration="mock",
            code="mock.document.encryption_wiring",
        )
        if encrypted
        else resolved.resolved_codecs
    )

    return MockDocumentAdapter(
        spec=resolved,
        state=state,
        namespace=SPEC_NAME,
        read_model=PersonRead,
        codecs=codecs,
        domain_model=Person,
    )


def to_update(doc: PersonRead) -> PersonUpdate:
    return PersonUpdate(secret=doc.secret)


# ....................... #


@final
@attrs.define(slots=True, kw_only=True)
class DocumentMigrationHarness:
    """One document plane: the encrypted ports, and plain ports over the same rows."""

    query: Any
    command: Any
    plain_query: Any
    plain_command: Any
    backend: str


@final
@attrs.define(slots=True, kw_only=True)
class ObjectMigrationHarness:
    """One object plane: the encrypting route, and a plain route over the same bucket."""

    query: Any
    command: Any
    plain_query: Any
    plain_command: Any
    backend: str


DocumentCheck = Callable[[DocumentMigrationHarness], Awaitable[None]]
ObjectCheck = Callable[[ObjectMigrationHarness], Awaitable[None]]


# ....................... #


def _tampered(blob: bytes) -> bytes:
    """*blob* with its last byte flipped: the AEAD tag no longer authenticates."""

    return blob[:-1] + bytes([blob[-1] ^ 0x01])


def _relabelled(blob: bytes) -> bytes:
    """*blob* under an AEAD label outside the suite table."""

    envelope = unpack_envelope(blob)

    return pack_envelope(
        EncryptedEnvelope(
            alg="ROT-13",
            key_id=envelope.key_id,
            key_version=envelope.key_version,
            nonce=envelope.nonce,
            wrapped_dek=envelope.wrapped_dek,
            ciphertext=envelope.ciphertext,
        )
    )


async def _stranger_envelope() -> bytes:
    ring = Keyring(
        kms=MockKeyManagement(),
        aead=AesGcmAead(),
        directory=StaticKeyDirectory(KeyRef(key_id=STRANGER_KEY_ID)),
    )

    return await ring.encrypt(b'"stranger"', tenant=None)


async def _write_raw(h: DocumentMigrationHarness, pk: UUID, raw: str) -> None:
    stored = await h.plain_query.get(pk)
    await h.plain_command.update(pk, stored.rev, PersonUpdate(secret=raw))


async def seed_damaged_documents(h: DocumentMigrationHarness) -> dict[str, Any]:
    """Seven rows: three sealed under the target, one tampered, one relabelled, one under a
    stranger key and one plaintext. Returns the ids and the expected unreadable items."""

    ids = [
        (await h.command.create(PersonCreate(name=f"p{n}", secret=f"s{n}"))).id for n in range(7)
    ]
    ids.sort()
    good, tampered, relabelled, stranger, plain = ids[0:3], ids[3], ids[4], ids[5], ids[6]

    def raw(pk: UUID) -> Awaitable[Any]:
        return h.plain_query.get(pk)

    sealed = base64.b64decode((await raw(tampered)).secret)
    await _write_raw(h, tampered, base64.b64encode(_tampered(sealed)).decode())

    sealed = base64.b64decode((await raw(relabelled)).secret)
    await _write_raw(h, relabelled, base64.b64encode(_relabelled(sealed)).decode())

    await _write_raw(h, stranger, base64.b64encode(await _stranger_envelope()).decode())
    await _write_raw(h, plain, "legacy plaintext")

    return {
        "ids": ids,
        "good": good,
        "plain": plain,
        "unreadable": {
            UnreadableItem(id=str(tampered), code="core.crypto.aead_auth_failed"),
            UnreadableItem(id=str(relabelled), code="core.crypto.unknown_suite"),
            UnreadableItem(id=str(stranger), code="core.crypto.key_id_unauthorized"),
        },
    }


# ....................... #


async def check_a_sweep_lists_each_unreadable_row_and_goes_on(
    h: DocumentMigrationHarness,
) -> None:
    """A tampered envelope, an unknown suite and an unauthorized key are each listed by id and
    code; the pass goes on past them, and the plaintext row is sealed."""

    seeded = await seed_damaged_documents(h)

    survey = await verify_documents(h.query, suites={WHOLE}, key=TARGET, chunk_size=CHUNK)

    assert set(survey.unreadable_items) == seeded["unreadable"], h.backend
    assert survey.plaintext == 1
    assert survey.plaintext_items == (
        UnreadableItem(id=str(seeded["plain"]), code=PLAINTEXT_REJECTED_CODE),
    ), h.backend
    assert survey.read == 4
    assert set(survey.failures) == {"unreadable", "plaintext"}

    report = await reencrypt_documents(
        h.query, h.command, to_update=to_update, chunk_size=CHUNK, isolate=True
    )

    assert set(report.unreadable_items) == seeded["unreadable"], h.backend
    assert report.rewritten == 4
    assert report.contended == report.skipped_missing == report.unchanged == 0, h.backend
    assert report.last == str(seeded["ids"][-1])

    after = await verify_documents(h.query, suites={WHOLE}, key=TARGET, chunk_size=CHUNK)

    assert (after.plaintext, after.plaintext_items) == (0, ())
    assert set(after.failures) == {"unreadable"}
    assert (await h.query.get(seeded["plain"])).secret == "legacy plaintext"


async def check_without_isolation_the_first_unreadable_row_stops_the_sweep(
    h: DocumentMigrationHarness,
) -> None:
    """Today's default: the first row that does not open raises, as it always has."""

    seeded = await seed_damaged_documents(h)

    with pytest.raises(CoreException) as stopped:
        await reencrypt_documents(h.query, h.command, to_update=to_update, chunk_size=CHUNK)

    assert stopped.value.code in {item.code for item in seeded["unreadable"]}, h.backend


async def check_a_failed_write_stops_the_pass_and_it_resumes(
    h: DocumentMigrationHarness,
) -> None:
    """A write refused by the store stops the pass with nothing counted for its batch; the
    pass resumes from the last checkpoint and finishes with every row counted once."""

    for n in range(25):
        await h.command.create(PersonCreate(name=f"p{n}", secret=f"s{n}"))

    writes = 0

    class _FullDisk:
        async def update(self, *args: Any, **kwargs: Any) -> Any:
            nonlocal writes
            writes += 1

            if writes == CHUNK + 4:
                raise CoreException.infrastructure("No space left on the device")

            return await h.command.update(*args, **kwargs)

    checkpoints: list[ReencryptReport] = []

    async def keep(report: ReencryptReport) -> None:
        checkpoints.append(report)

    with pytest.raises(CoreException) as stopped:
        await reencrypt_documents(
            h.query,
            _FullDisk(),
            to_update=to_update,
            chunk_size=CHUNK,
            isolate=True,
            on_batch=keep,
        )

    assert stopped.value.kind is ExceptionKind.INFRASTRUCTURE
    assert [c.rewritten for c in checkpoints] == [CHUNK], h.backend

    resumed = await reencrypt_documents(
        h.query,
        h.command,
        to_update=to_update,
        chunk_size=CHUNK,
        after=checkpoints[-1].last,
    )

    assert checkpoints[-1].rewritten + resumed.rewritten == 25
    assert checkpoints[-1].unchanged == resumed.unchanged == 0, h.backend


async def check_a_failed_read_stops_the_pass_and_counts_nothing(
    h: DocumentMigrationHarness,
) -> None:
    """A read failing for a service outage (a KMS outage, say) is not a data error: it stops
    the pass with its checkpoint, and nothing is listed as unreadable."""

    for n in range(15):
        await h.command.create(PersonCreate(name=f"p{n}", secret=f"s{n}"))

    class _Outage:
        def __getattr__(self, name: str) -> Any:
            return getattr(h.query, name)

        async def find_stream(self, *args: Any, **kwargs: Any) -> AsyncIterator[Any]:
            served = 0

            async for batch in h.query.find_stream(*args, **kwargs):
                if served:
                    raise CoreException.infrastructure("KMS unavailable")

                served += 1
                yield batch

    checkpoints: list[ReencryptReport] = []

    async def keep(report: ReencryptReport) -> None:
        checkpoints.append(report)

    with pytest.raises(CoreException):
        await reencrypt_documents(
            _Outage(),
            h.command,
            to_update=to_update,
            chunk_size=CHUNK,
            isolate=True,
            on_batch=keep,
        )

    assert [(c.rewritten, c.unreadable) for c in checkpoints] == [(CHUNK, 0)], h.backend

    resumed = await reencrypt_documents(
        h.query, h.command, to_update=to_update, after=UUID(checkpoints[-1].last)
    )

    assert resumed.rewritten == 15 - CHUNK
    assert resumed.unchanged == 0, h.backend


async def check_an_isolating_filtered_sweep_re_reads_each_row_through_its_filter(
    h: DocumentMigrationHarness,
) -> None:
    """A batch that does not open is read again one row at a time, each through the pass's
    filter and its id together: every row still matching is found, and each unreadable one
    listed."""

    seeded = await seed_damaged_documents(h)

    report = await reencrypt_documents(
        h.query,
        h.command,
        to_update=to_update,
        filters={"$values": {"rev": {"$gte": 1}}},
        chunk_size=CHUNK,
        isolate=True,
    )

    assert set(report.unreadable_items) == seeded["unreadable"], h.backend
    assert (report.rewritten, report.skipped_missing) == (4, 0), h.backend


async def check_a_paged_verify_counts_each_document_once(h: DocumentMigrationHarness) -> None:
    """A verify walking in pages counts each document's envelope once: never the row a page
    fetches past its limit to learn whether another page follows."""

    for n in range(25):
        await h.command.create(PersonCreate(name=f"p{n}", secret=f"s{n}"))

    report = await verify_documents(h.query, suites={WHOLE}, key=TARGET, chunk_size=CHUNK)

    assert (report.read, sum(report.envelopes.values())) == (25, 25), h.backend
    assert report.passed, h.backend


DOCUMENT_MIGRATION_BATTERY: tuple[DocumentCheck, ...] = (
    check_a_sweep_lists_each_unreadable_row_and_goes_on,
    check_without_isolation_the_first_unreadable_row_stops_the_sweep,
    check_a_failed_write_stops_the_pass_and_it_resumes,
    check_a_failed_read_stops_the_pass_and_counts_nothing,
    check_a_paged_verify_counts_each_document_once,
    check_an_isolating_filtered_sweep_re_reads_each_row_through_its_filter,
)


# ....................... #


async def _one(data: bytes) -> AsyncIterator[bytes]:
    yield data


async def check_an_object_sweep_lists_each_unreadable_object_and_goes_on(
    h: ObjectMigrationHarness,
) -> None:
    """A tampered object is listed by key and code, a plaintext object is listed by key by the
    verify and sealed by the sweep, and the pass goes on past both."""

    whole = await h.command.upload(UploadedObject(filename="whole.txt", data=b"whole"))
    streamed = await h.command.upload_stream(_one(b"streamed"), filename="streamed.txt")
    victim = await h.command.upload(UploadedObject(filename="victim.txt", data=b"victim"))
    plain = await h.plain_command.upload(UploadedObject(filename="plain.txt", data=b"plain"))

    raw = (await h.plain_query.download(victim.key)).data
    await h.plain_command.overwrite_stream(victim.key, _one(_tampered(raw)))

    expected = {UnreadableItem(id=victim.key, code="core.crypto.aead_auth_failed")}

    survey = await verify_objects(h.query, suites={WHOLE, CHUNKED}, key=TARGET)

    assert set(survey.unreadable_items) == expected, h.backend
    assert survey.plaintext == 1
    assert survey.plaintext_items == (
        UnreadableItem(id=plain.key, code=PLAINTEXT_REJECTED_CODE),
    ), h.backend
    assert survey.read == 3
    assert survey.envelopes and survey.off_target == 0
    assert set(survey.failures) == {"unreadable", "plaintext"}

    report = await reencrypt_objects(h.query, h.command, isolate=True)

    assert set(report.unreadable_items) == expected, h.backend
    assert report.rewritten == 3

    after = await verify_objects(h.query, suites={WHOLE, CHUNKED}, key=TARGET)

    assert (after.plaintext, after.plaintext_items) == (0, ())
    assert set(after.failures) == {"unreadable"}

    for stored, data in ((whole, b"whole"), (streamed, b"streamed"), (plain, b"plain")):
        assert (await h.query.download(stored.key)).data == data


async def check_an_object_read_failure_stops_the_sweep(h: ObjectMigrationHarness) -> None:
    """A service failure under the read stops the pass even when it isolates items."""

    await h.command.upload(UploadedObject(filename="a.txt", data=b"a"))

    class _Outage:
        def __getattr__(self, name: str) -> Any:
            return getattr(h.query, name)

        async def download_stream(self, key: str) -> Any:
            raise CoreException.infrastructure("KMS unavailable")

    with pytest.raises(CoreException) as stopped:
        await reencrypt_objects(_Outage(), h.command, isolate=True)

    assert stopped.value.kind is ExceptionKind.INFRASTRUCTURE, h.backend


OBJECT_MIGRATION_BATTERY: tuple[ObjectCheck, ...] = (
    check_an_object_sweep_lists_each_unreadable_object_and_goes_on,
    check_an_object_read_failure_stops_the_sweep,
)
