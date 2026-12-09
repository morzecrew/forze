"""Plaintext acceptance at every encrypting decoder: the shared matrix, run per decoder, plus
the cases one decoder owns (ranged reads, stricter-wins on fields, counting and logging)."""

from __future__ import annotations

import base64
from datetime import timedelta
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID, uuid4

import attrs
import pytest
from pydantic import BaseModel

from forze.application.contracts.cache import CacheSpec
from forze.application.contracts.crypto import (
    ENCRYPTED_PAYLOAD_KEY,
    PLAINTEXT_REJECTED_CODE,
    TOLERATE,
    LegacyPlaintext,
    PlaintextAcceptance,
    PlaintextAcceptanceDepKey,
    PlaintextGate,
    plaintext_gate,
    plaintext_reads,
)
from forze.application.contracts.search import SearchResultSnapshotSpec, SearchSpec
from forze.application.contracts.secrets import ExchangedCredential
from forze.application.contracts.storage.value_objects import UploadedObject
from forze.application.integrations.crypto import (
    MESSAGE_PAYLOAD_DOMAIN,
    DeterministicFieldCipher,
    EncryptingModelCodec,
    Keyring,
    decrypt_payload,
    encrypt_payload,
)
from forze.application.integrations.document.cache import DocumentCache
from forze.application.integrations.idempotency.encryption import EncryptingIdempotencyPort
from forze.application.integrations.search.snapshot import SearchResultSnapshot
from forze.application.integrations.storage.adapter import ObjectStorageAdapter
from forze.base.crypto import ENVELOPE_B64_PREFIX
from forze.base.exceptions import CoreException
from forze.base.primitives import utcnow
from forze.base.serialization import PydanticModelCodec, default_model_codec
from forze_localfs.kernel.client import LocalFsClient
from forze_mock import MockRotatingCredentialStore, MockState
from forze_mock.adapters import MockCacheAdapter
from tests.support.plaintext_acceptance_conformance import (
    MALFORMED_ENVELOPE,
    MISS,
    AcceptanceSource,
    acceptance,
    assert_acceptance,
    flip_last_byte,
    flip_last_byte_b64,
    keyring,
)
from tests.support.rotating_credentials import REF, FakeCounterparty

# ----------------------- #

_PAYLOAD = {"order": 7}


def _payload_source() -> AcceptanceSource:
    async def store(kind: str, ring: Keyring) -> Any:
        sealed = await encrypt_payload(
            ring, _PAYLOAD, domain=MESSAGE_PAYLOAD_DOMAIN, tenant_id=None, record_id="r1"
        )
        ciphertext = sealed[ENCRYPTED_PAYLOAD_KEY]

        return {
            "plaintext": _PAYLOAD,
            # One key named like the wrapper's, but not a string: not a wrapper.
            "wrapper_shaped": {ENCRYPTED_PAYLOAD_KEY: 7},
            "tampered": {ENCRYPTED_PAYLOAD_KEY: flip_last_byte_b64(ciphertext)},
            "malformed": {ENCRYPTED_PAYLOAD_KEY: base64.b64encode(MALFORMED_ENVELOPE).decode()},
        }.get(kind, sealed)

    async def read(stored: Any, ring: Keyring, gate: PlaintextGate) -> Any:
        return await decrypt_payload(
            ring,
            stored,
            domain=MESSAGE_PAYLOAD_DOMAIN,
            tenant_id=None,
            record_id="r1",
            accept=gate,
        )

    return AcceptanceSource(
        name="outbox:orders",
        store=store,
        read=read,
        expected={
            "plaintext": _PAYLOAD,
            "wrapper_shaped": {ENCRYPTED_PAYLOAD_KEY: 7},
            "valid": _PAYLOAD,
        },
    )


# ....................... #


class _Profile(BaseModel):
    id: str
    email: str


def _codec(ring: Keyring, gate: PlaintextGate, **kwargs: Any) -> EncryptingModelCodec[_Profile]:
    return EncryptingModelCodec(
        inner=default_model_codec(_Profile),
        cipher=ring,
        fields=frozenset({"email"}),
        tenant_provider=lambda: None,
        accept=gate,
        **kwargs,
    )


def _fields_source() -> AcceptanceSource:
    async def store(kind: str, ring: Keyring) -> Any:
        codec = _codec(ring, TOLERATE)
        await codec.prepare_encrypt()
        sealed = codec.encode_persistence_mapping(_Profile(id="1", email="alice@example.com"))
        email = {
            "plaintext": "alice@example.com",
            # The envelope's base64 prefix, then text that is not base64.
            "wrapper_shaped": f"{ENVELOPE_B64_PREFIX}%%",
            "tampered": flip_last_byte_b64(sealed["email"]),
            "malformed": base64.b64encode(MALFORMED_ENVELOPE).decode(),
        }.get(kind, sealed["email"])

        return {"id": "1", "email": email}

    async def read(stored: Any, ring: Keyring, gate: PlaintextGate) -> Any:
        codec = _codec(ring, gate)
        await codec.prepare_decrypt([stored])

        return codec.decode_mapping(stored).email

    return AcceptanceSource(
        name="fields:profiles",
        store=store,
        read=read,
        expected={
            "plaintext": "alice@example.com",
            "wrapper_shaped": f"{ENVELOPE_B64_PREFIX}%%",
            "valid": "alice@example.com",
        },
    )


# ....................... #


async def _bucket(_spec: object, _tenant_id: UUID | None) -> str:
    return "bucket"


def _storage(root: Path, ring: Keyring | None, gate: PlaintextGate) -> ObjectStorageAdapter:
    return ObjectStorageAdapter(
        client=LocalFsClient(root=root),
        bucket_spec="bucket",
        resolve_bucket=_bucket,
        cipher=ring,
        accept=gate,
    )


def _storage_source(root: Path, *, stream: bool) -> AcceptanceSource:
    async def store(kind: str, ring: Keyring) -> Any:
        sealed = await _storage(root, ring, TOLERATE).upload(
            UploadedObject(filename="f.bin", data=b"secret bytes")
        )

        if kind in ("valid", "kms_unavailable", "kms_timeout"):
            return sealed.key

        raw = await _storage(root, None, TOLERATE).download(sealed.key)
        data = {
            "plaintext": b"legacy bytes",
            # The envelope magic's first three bytes, and nothing after them.
            "wrapper_shaped": b"FZE",
            "tampered": flip_last_byte(raw.data),
            "malformed": MALFORMED_ENVELOPE,
        }[kind]
        written = await _storage(root, None, TOLERATE).upload(
            UploadedObject(filename="f.bin", data=data)
        )

        return written.key

    async def read(key: str, ring: Keyring, gate: PlaintextGate) -> Any:
        adapter = _storage(root, ring, gate)

        if not stream:
            return (await adapter.download(key)).data

        out = bytearray()
        async for piece in (await adapter.download_stream(key)).chunks:
            out += piece

        return bytes(out)

    return AcceptanceSource(
        name="storage:avatars",
        store=store,
        read=read,
        expected={
            "plaintext": b"legacy bytes",
            "wrapper_shaped": b"FZE",
            "valid": b"secret bytes",
        },
    )


# ....................... #


def _idempotency(ring: Keyring, gate: PlaintextGate) -> EncryptingIdempotencyPort:
    return EncryptingIdempotencyPort(
        inner=object(),  # type: ignore[arg-type]
        cipher=ring,
        tenant_provider=lambda: None,
        accept=gate,
    )


def _idempotency_source() -> AcceptanceSource:
    async def store(kind: str, ring: Keyring) -> Any:
        sealed = await _idempotency(ring, TOLERATE)._seal("op", "k1", b'{"ok":true}')

        return {
            "plaintext": b'{"ok":true}',
            "wrapper_shaped": b"FZE",
            "tampered": flip_last_byte(sealed),
            "malformed": MALFORMED_ENVELOPE,
        }.get(kind, sealed)

    async def read(stored: bytes, ring: Keyring, gate: PlaintextGate) -> Any:
        return await _idempotency(ring, gate)._open("op", "k1", stored)

    return AcceptanceSource(
        name="idempotency:orders",
        store=store,
        read=read,
        expected={"plaintext": b'{"ok":true}', "wrapper_shaped": b"FZE", "valid": b'{"ok":true}'},
    )


# ....................... #


def _snapshot(ring: Keyring, gate: PlaintextGate) -> SearchResultSnapshot:
    return SearchResultSnapshot(
        store=object(),  # type: ignore[arg-type]
        cipher=ring,
        accept=gate,
    )


def _snapshot_source() -> AcceptanceSource:
    record = '{"id":"1"}'
    prefix = "\x01fz.snap:"

    async def store(kind: str, ring: Keyring) -> Any:
        (sealed,) = await _snapshot(ring, TOLERATE)._seal_ids([record], run_id="run-1")

        return {
            "plaintext": record,
            # The sealed-key sentinel without its closing colon: not a sealed key.
            "wrapper_shaped": prefix[:-1],
            "tampered": prefix + flip_last_byte_b64(sealed[len(prefix) :]),
            "malformed": prefix + base64.b64encode(MALFORMED_ENVELOPE).decode(),
        }.get(kind, sealed)

    async def read(stored: str, ring: Keyring, gate: PlaintextGate) -> Any:
        opened = await _snapshot(ring, gate)._open_ids([stored], run_id="run-1")

        return MISS if opened is None else opened[0]

    return AcceptanceSource(
        name="snapshot:notes",
        store=store,
        read=read,
        expected={"plaintext": record, "wrapper_shaped": prefix[:-1], "valid": record},
        cache_like=True,
    )


# ....................... #


class _Doc(BaseModel):
    id: UUID
    secret: str


_DOC = _Doc(id=uuid4(), secret="fixture-7chr")


def _document_cache(ring: Keyring | None, gate: PlaintextGate) -> DocumentCache[_Doc]:
    return DocumentCache(
        read_model_type=_Doc,
        read_codec=PydanticModelCodec(_Doc),
        document_name="docs",
        cache=MockCacheAdapter(state=MockState(), namespace="docs"),
        cipher=ring,
        cipher_tenant=lambda: None,
        accept=gate,
    )


def _cache_source() -> AcceptanceSource:
    async def store(kind: str, ring: Keyring) -> Any:
        sealed = await _document_cache(ring, TOLERATE)._encode_cache_value(_DOC, pk=_DOC.id)
        ciphertext = sealed[ENCRYPTED_PAYLOAD_KEY]

        if kind in ("plaintext", "wrapper_shaped"):
            return await _document_cache(None, TOLERATE)._encode_cache_value(_DOC, pk=_DOC.id)

        return {
            "tampered": {ENCRYPTED_PAYLOAD_KEY: flip_last_byte_b64(ciphertext)},
            "malformed": {ENCRYPTED_PAYLOAD_KEY: base64.b64encode(MALFORMED_ENVELOPE).decode()},
        }.get(kind, sealed)

    async def read(stored: Any, ring: Keyring, gate: PlaintextGate) -> Any:
        decoded = await _document_cache(ring, gate)._decode_cached_or_miss(stored, pk=_DOC.id)

        return MISS if decoded is None else decoded[0].secret

    return AcceptanceSource(
        name="cache:docs",
        store=store,
        read=read,
        expected={
            "plaintext": "fixture-7chr",
            "wrapper_shaped": "fixture-7chr",
            "valid": "fixture-7chr",
        },
        cache_like=True,
    )


# ....................... #


def _credentials(state: MockState, ring: Keyring | None, gate: PlaintextGate) -> Any:
    return MockRotatingCredentialStore(
        state=state, exchanger=FakeCounterparty(), cipher=ring, accept=gate
    )


def _credentials_source() -> AcceptanceSource:
    async def store(kind: str, ring: Keyring) -> Any:
        state = MockState()
        sealing = None if kind == "plaintext" else ring
        await _credentials(state, sealing, TOLERATE).put(
            REF, ExchangedCredential(access_token="tok", refresh_token="r")
        )
        document = next(iter(state.identity["rotating_credentials"].values()))
        ciphertext = document["payload"].get(ENCRYPTED_PAYLOAD_KEY, "")
        replaced = {
            "wrapper_shaped": {ENCRYPTED_PAYLOAD_KEY: 7},
            "tampered": {ENCRYPTED_PAYLOAD_KEY: flip_last_byte_b64(ciphertext or "AAAA")},
            "malformed": {ENCRYPTED_PAYLOAD_KEY: base64.b64encode(MALFORMED_ENVELOPE).decode()},
        }

        if kind in replaced:
            document["payload"] = replaced[kind]

        return state

    async def read(state: MockState, ring: Keyring, gate: PlaintextGate) -> Any:
        return (await _credentials(state, ring, gate).get(REF)).access_token

    return AcceptanceSource(
        name="rotating_credential:store",
        store=store,
        read=read,
        # A payload with no token reads as an empty one.
        expected={"plaintext": "tok", "wrapper_shaped": "", "valid": "tok"},
    )


# ....................... #


@pytest.mark.parametrize(
    "build",
    [
        _payload_source,
        _fields_source,
        _idempotency_source,
        _snapshot_source,
        _cache_source,
        _credentials_source,
    ],
    ids=["payload", "fields", "idempotency", "snapshot", "cache", "rotating_credentials"],
)
async def test_every_decoder_answers_the_matrix(build: Any) -> None:
    await assert_acceptance(build())


@pytest.mark.parametrize("stream", [False, True], ids=["download", "download_stream"])
async def test_object_storage_answers_the_matrix(tmp_path: Path, stream: bool) -> None:
    await assert_acceptance(_storage_source(tmp_path, stream=stream))


# ....................... #


async def test_a_ranged_read_of_plaintext_is_judged_by_the_gate(tmp_path: Path) -> None:
    written = await _storage(tmp_path, None, TOLERATE).upload(
        UploadedObject(filename="f.bin", data=b"legacy bytes")
    )
    tolerant = _storage(tmp_path, keyring(), acceptance("tolerate", "storage:a").gate("storage:a"))
    strict = _storage(tmp_path, keyring(), acceptance("reject", "storage:a").gate("storage:a"))

    assert (await tolerant.download_range(written.key, start=0, end=5)).data == b"legacy"

    with pytest.raises(CoreException) as refused:
        await strict.download_range(written.key, start=0, end=5)

    assert refused.value.code == PLAINTEXT_REJECTED_CODE


async def test_a_refused_stream_closes_its_reads_before_it_raises(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The raw reads hold a client scope that binds context variables: it must end in the
    # consuming task, not later in a finalizer.
    written = await _storage(tmp_path, None, TOLERATE).upload(
        UploadedObject(filename="f.bin", data=b"legacy bytes")
    )
    strict = _storage(tmp_path, keyring(), acceptance("reject", "storage:a").gate("storage:a"))
    raw_ranges = ObjectStorageAdapter._raw_ranges
    closed: list[bool] = []

    async def recording(self: ObjectStorageAdapter, *args: Any) -> Any:
        try:
            async for piece in raw_ranges(self, *args):
                yield piece

        finally:
            closed.append(True)

    monkeypatch.setattr(ObjectStorageAdapter, "_raw_ranges", recording)
    chunks = (await strict.download_stream(written.key)).chunks

    with pytest.raises(CoreException) as refused:
        async for _ in chunks:
            pass

    assert refused.value.code == PLAINTEXT_REJECTED_CODE
    assert closed == [True]


@pytest.mark.parametrize("beta", [None, 1.0], ids=["sealed", "early-refresh"])
async def test_a_cache_body_never_meets_the_field_gate(beta: float | None) -> None:
    # The factories pass the field-encrypting codec as the cache's read codec. A cache body holds
    # the document's fields in clear inside its own seal, so the gate for stored rows never runs.
    ring = keyring()
    fields = EncryptingModelCodec(
        inner=default_model_codec(_Doc),
        cipher=ring,
        fields=frozenset({"secret"}),
        tenant_provider=lambda: None,
        accept=acceptance("reject", "fields:docs").gate("fields:docs"),
    )
    cache = attrs.evolve(
        _document_cache(ring, TOLERATE),
        read_codec=fields,
        cache_spec=CacheSpec(name="docs", early_refresh_beta=beta),
    )
    stored = await cache._encode_cache_value(_DOC, pk=_DOC.id)
    before = plaintext_reads()

    decoded = await cache._decode_cached_or_miss(stored, pk=_DOC.id)

    assert decoded is not None
    assert decoded[0] == _DOC
    assert plaintext_reads() == before


@attrs.define(slots=True, frozen=True)
class _CodecWithInner(PydanticModelCodec[_Doc]):
    inner: object = None
    """Nothing to do with field encryption: a codec of its own may name an attribute so."""


async def test_a_cache_body_decodes_with_its_own_codec_whatever_its_attributes() -> None:
    cache = attrs.evolve(_document_cache(keyring(), TOLERATE), read_codec=_CodecWithInner(_Doc))
    stored = await cache._encode_cache_value(_DOC, pk=_DOC.id)

    decoded = await cache._decode_cached_or_miss(stored, pk=_DOC.id)

    assert decoded is not None
    assert decoded[0] == _DOC


# ....................... #


class TestStricterWins:
    """A spec's own ``reject_plaintext`` holds whatever the deployment declares."""

    @pytest.mark.parametrize("mode", ["tolerate", "allowed"])
    async def test_a_strict_field_refuses_under_a_tolerant_deployment(self, mode: str) -> None:
        codec = _codec(
            keyring(),
            acceptance(mode, "fields:profiles").gate("fields:profiles"),
            reject_plaintext=True,
        )
        stored = {"id": "1", "email": "alice@example.com"}
        await codec.prepare_decrypt([stored])

        with pytest.raises(CoreException) as refused:
            codec.decode_mapping(stored)

        assert refused.value.code == PLAINTEXT_REJECTED_CODE
        # The error names the field, never the value.
        assert "alice@example.com" not in str(refused.value)

    async def test_the_deployment_s_reject_makes_a_tolerant_field_strict(self) -> None:
        codec = _codec(keyring(), acceptance("reject", "fields:p").gate("fields:p"))
        stored = {"id": "1", "email": "alice@example.com"}
        await codec.prepare_decrypt([stored])

        with pytest.raises(CoreException) as refused:
            codec.decode_mapping(stored)

        assert refused.value.code == PLAINTEXT_REJECTED_CODE

    @pytest.mark.parametrize("mode", ["tolerate", "reject", "allowed"])
    async def test_the_id_less_binding_is_tried_only_where_plaintext_is_tolerated(
        self, mode: str
    ) -> None:
        ring = keyring()
        legacy = _codec(ring, TOLERATE)  # sealed before the field bound its record id
        await legacy.prepare_encrypt()
        stored = legacy.encode_persistence_mapping(_Profile(id="1", email="alice@example.com"))
        bound = _codec(ring, acceptance(mode, "fields:p").gate("fields:p"), record_id_field="id")
        await bound.prepare_decrypt([stored])

        if mode == "reject":
            with pytest.raises(CoreException) as refused:
                bound.decode_mapping(stored)

            assert refused.value.code == "core.crypto.aead_auth_failed"
        else:
            assert bound.decode_mapping(stored).email == "alice@example.com"


# ....................... #


class TestTheGateResolves:
    def test_with_no_declaration_registered_every_source_tolerates(self) -> None:
        deps = _Deps({})

        gate = plaintext_gate(deps, "outbox:orders")

        assert gate == PlaintextGate(source="outbox:orders", rejects=False)

    def test_an_allowance_loosens_only_the_source_it_names(self) -> None:
        declared = PlaintextAcceptance(
            default="reject",
            allow=(
                LegacyPlaintext(
                    source="outbox:orders",
                    until=utcnow() + timedelta(days=365),
                    owner="data team",
                    reason="backfill",
                ),
            ),
        )
        deps = _Deps({PlaintextAcceptanceDepKey: declared})

        assert not plaintext_gate(deps, "outbox:orders").rejects
        assert plaintext_gate(deps, "outbox:refunds").rejects

    def test_an_allowance_covers_a_source_whose_spec_name_is_padded(self) -> None:
        # A spec name may carry surrounding whitespace, an allowance's name may not.
        declared = acceptance("allowed", "outbox:orders")  # under reject
        deps = _Deps({PlaintextAcceptanceDepKey: declared})

        gate = plaintext_gate(deps, "outbox:orders ")

        assert gate == PlaintextGate(source="outbox:orders ", rejects=False)


class _Deps:
    def __init__(self, values: dict[Any, Any]) -> None:
        self._values = values

    def exists(self, key: Any, /) -> bool:
        return key in self._values

    def provide(self, key: Any, /) -> Any:
        return self._values[key]


# ....................... #


class TestCountingAndLogging:
    def test_a_tolerated_value_is_counted_and_its_source_named_once(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from forze.application.contracts.crypto import plaintext as module

        spy = MagicMock()
        monkeypatch.setattr(module, "logger", spy)
        source = f"queue:{uuid4().hex}"
        gate = PlaintextAcceptance().gate(source)
        before = plaintext_reads()[0].get("queue", 0)

        gate.admit()
        gate.admit()

        assert plaintext_reads()[0]["queue"] == before + 2
        assert [c.args[1:] for c in spy.warning.call_args_list] == [(source,)]

    def test_tolerate_names_no_source_and_counts_nothing(self) -> None:
        before = plaintext_reads()

        TOLERATE.admit()

        assert plaintext_reads() == before

    def test_a_refusal_is_counted_under_the_plane_and_carries_no_value(self) -> None:
        gate = acceptance("reject", "stream:events").gate("stream:events")
        before = plaintext_reads()[1].get("stream", 0)

        with pytest.raises(CoreException) as refused:
            gate.admit()

        assert plaintext_reads()[1]["stream"] == before + 1
        assert refused.value.code == PLAINTEXT_REJECTED_CODE
        assert "stream:events" in str(refused.value)


# ....................... #


class _Searchable(BaseModel):
    id: str
    email: Any


def _searchable_codec(gate: PlaintextGate) -> EncryptingModelCodec[_Searchable]:
    return EncryptingModelCodec(
        inner=default_model_codec(_Searchable),
        cipher=keyring(),
        fields=frozenset(),
        searchable_fields=frozenset({"email"}),
        deterministic=DeterministicFieldCipher(root=b"x" * 32),
        tenant_provider=lambda: None,
        accept=gate,
    )


class TestSearchableFields:
    """A searchable value carries no marker, so every value that does not open is judged."""

    @pytest.mark.parametrize("value", [7, "abcd"], ids=["not_text", "base64_not_ciphertext"])
    async def test_a_tolerated_value_is_returned_and_counted(self, value: Any) -> None:
        codec = _searchable_codec(acceptance("tolerate", "fields:s").gate("fields:s"))
        before = plaintext_reads()[0].get("fields", 0)

        assert codec.decode_mapping({"id": "1", "email": value}).email == value
        assert plaintext_reads()[0]["fields"] == before + 1

    @pytest.mark.parametrize("value", [7, "abcd"], ids=["not_text", "base64_not_ciphertext"])
    async def test_it_is_refused_under_reject(self, value: Any) -> None:
        codec = _searchable_codec(acceptance("reject", "fields:s").gate("fields:s"))

        with pytest.raises(CoreException) as refused:
            codec.decode_mapping({"id": "1", "email": value})

        assert refused.value.code == PLAINTEXT_REJECTED_CODE


async def test_a_refused_snapshot_page_reads_as_absent() -> None:
    class _Row(BaseModel):
        id: int

    store = MagicMock()
    store.get_id_range = AsyncMock(
        return_value=[SearchResultSnapshot.result_record_key_string(_Row(id=9))]
    )
    store.get_meta = AsyncMock()
    snapshot = SearchResultSnapshot(
        store=store,
        cipher=keyring(),
        accept=acceptance("reject", "snapshot:t").gate("snapshot:t"),
    )

    page = await snapshot.read_simple_result_snapshot(
        rs_spec=SearchResultSnapshotSpec(
            name="snap", enabled=True, ttl=timedelta(minutes=5), max_ids=100, chunk_size=10
        ),
        snap_opt={"id": "r1"},
        fp_computed="fp",
        spec=SearchSpec(name="t", model_type=_Row, fields=["id"]),
        pagination={"offset": 0, "limit": 5},
        return_type=None,
        return_fields=None,
        return_count=True,
    )

    assert page is None
    store.get_meta.assert_not_awaited()
