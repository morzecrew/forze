"""RFC 0104 P2 storage parity: v2 whole objects, streams and ranged reads."""

from __future__ import annotations

from collections.abc import AsyncIterator
from pathlib import Path

import pytest

from forze.application.contracts.crypto import (
    AesGcmAead,
    ChaCha20Poly1305Aead,
    CryptoPolicy,
    KeyRef,
    StaticKeyDirectory,
)
from forze.application.contracts.storage import UploadedObject
from forze.application.integrations.crypto import Keyring
from forze.application.integrations.storage.adapter import ObjectStorageAdapter
from forze.base.crypto import parse_chunked_header_v2
from forze.base.exceptions import CoreException
from forze_localfs import LocalFsClient
from forze_mock import MockKeyManagement

pytestmark = pytest.mark.unit


async def _resolve_bucket(_spec: str, _tenant_id: object) -> str:
    return "bucket"


def _adapter(client: LocalFsClient, aead: object) -> ObjectStorageAdapter:
    all_v2 = frozenset(
        {
            "fzev2/aes-256-gcm",
            "fzec2/aes-256-gcm",
            "fzev2/chacha20-poly1305",
            "fzec2/chacha20-poly1305",
        }
    )
    primitive = "aes-256-gcm" if isinstance(aead, AesGcmAead) else "chacha20-poly1305"
    issue = frozenset({f"fzev2/{primitive}", f"fzec2/{primitive}"})
    ring = Keyring(
        kms=MockKeyManagement(),
        aead=aead,  # type: ignore[arg-type]
        directory=StaticKeyDirectory(KeyRef(key_id="cmk")),
        policy=CryptoPolicy(name="v2", suites={"issue": issue, "read": all_v2}, mode="report"),
        min_reader_generation=2,
    )
    return ObjectStorageAdapter(
        client=client,  # type: ignore[arg-type]
        bucket_spec="bucket",
        resolve_bucket=_resolve_bucket,
        cipher=ring,
    )


async def _pieces(data: bytes, size: int = 37) -> AsyncIterator[bytes]:
    for i in range(0, len(data), size):
        yield data[i : i + size]


async def _collect(source: AsyncIterator[bytes]) -> bytes:
    out = bytearray()
    async for piece in source:
        out += piece
    return bytes(out)


@pytest.fixture
async def localfs(tmp_path: Path) -> LocalFsClient:
    client = LocalFsClient(root=tmp_path)
    await client.startup()
    await client.ensure_bucket("bucket")
    return client


@pytest.mark.parametrize("aead", [AesGcmAead(), ChaCha20Poly1305Aead()])
async def test_storage_v2_whole_and_streaming_roundtrip_and_ranges(
    localfs: LocalFsClient, aead: object
) -> None:
    adapter = _adapter(localfs, aead)
    whole_data = b"whole v2 object" * 10
    whole = await adapter.upload(UploadedObject(filename="w.bin", data=whole_data))
    downloaded = await adapter.download(whole.key)
    assert downloaded.data == whole_data

    data = bytes((i * 7) % 256 for i in range(300))
    stored = await adapter.upload_stream(_pieces(data), filename="s.bin", chunk_size=64)
    assert stored.size == len(data)
    stream_obj = await adapter.download_stream(stored.key)
    assert await _collect(stream_obj.chunks) == data

    assert (await adapter.download(stored.key)).data == data

    for start, end in ((0, None), (0, 10), (60, 70), (63, 64), (64, 65), (128, 192), (250, 299)):
        ranged = await adapter.download_range(stored.key, start=start, end=end)
        expected = data[start : (end + 1 if end is not None else len(data))]
        assert ranged.data == expected
        assert ranged.total_size == len(data)


async def test_tampering_a_v2_frame_outside_a_range_keeps_the_range_readable_and_inside_fails(
    localfs: LocalFsClient,
) -> None:
    adapter = _adapter(localfs, AesGcmAead())
    data = bytes((i * 7) % 256 for i in range(300))
    stored = await adapter.upload_stream(_pieces(data), filename="s.bin", chunk_size=64)
    raw = (await localfs.download_bytes("bucket", stored.key)).data
    header, offset = parse_chunked_header_v2(raw)
    stride = 1 + header.chunk_size + header.tag_size
    assert header.chunk_size == 64

    def _flip(blob: bytes, at: int) -> bytes:
        return blob[:at] + bytes([blob[at] ^ 1]) + blob[at + 1 :]

    # Flip a byte inside frame 2 (outside the [0, 10] range).
    outside = _flip(raw, offset + 2 * stride + 10)
    await localfs.upload_bytes(
        "bucket", stored.key, outside, content_type="application/octet-stream"
    )
    ranged = await adapter.download_range(stored.key, start=0, end=10)
    assert ranged.data == data[:11]
    with pytest.raises(CoreException):
        await adapter.download(stored.key)

    # Restore, then flip a byte inside frame 0 (inside the range).
    inside = _flip(raw, offset + 10)
    await localfs.upload_bytes(
        "bucket", stored.key, inside, content_type="application/octet-stream"
    )
    with pytest.raises(CoreException) as refused:
        await adapter.download_range(stored.key, start=0, end=10)
    assert refused.value.code == "core.crypto.aead_auth_failed"

    # Restore, then flip the final frame: the terminator check refuses the range.
    last_offset = offset + (len(data) // 64) * stride
    final_flipped = _flip(raw, last_offset + 5 + 10)
    await localfs.upload_bytes(
        "bucket", stored.key, final_flipped, content_type="application/octet-stream"
    )
    with pytest.raises(CoreException):
        await adapter.download_range(stored.key, start=0, end=10)


class _V1OnlyOpener:
    """A ChunkedStreamOpener implementing only the base v1 surface."""

    def __init__(self, inner: object) -> None:
        self._inner = inner
        self.chunk_size = inner.chunk_size  # type: ignore[attr-defined]
        self.header_len = inner.header_len  # type: ignore[attr-defined]

    def open_frame(self, index: int, frame: object) -> bytes:
        return self._inner.open_frame(index, frame)  # type: ignore[attr-defined,no-any-return]


class _V1OnlyCipher:
    """Delegates to a keyring but hides the optional v2 opener extension."""

    def __init__(self, inner: Keyring) -> None:
        self._inner = inner

    async def encrypt_stream(self, plaintext: object, **kw: object) -> object:
        return self._inner.encrypt_stream(plaintext, **kw)  # type: ignore[arg-type]

    async def decrypt_stream(self, ciphertext: object, **kw: object) -> object:
        return self._inner.decrypt_stream(ciphertext, **kw)  # type: ignore[arg-type]

    async def open_chunked_stream(self, header_bytes: bytes, **kw: object) -> _V1OnlyOpener:
        opener = await self._inner.open_chunked_stream(header_bytes, **kw)  # type: ignore[arg-type]
        return _V1OnlyOpener(opener)


async def test_a_v1_only_opener_still_serves_a_chunked_range(localfs: LocalFsClient) -> None:
    v1 = ObjectStorageAdapter(
        client=localfs,  # type: ignore[arg-type]
        bucket_spec="bucket",
        resolve_bucket=_resolve_bucket,
        cipher=Keyring(
            kms=MockKeyManagement(),
            aead=AesGcmAead(),
            directory=StaticKeyDirectory(KeyRef(key_id="cmk")),
        ),
    )
    data = bytes((i * 5) % 256 for i in range(180))
    stored = await v1.upload_stream(_pieces(data, 41), filename="v1.bin", chunk_size=64)

    # A protocol-conforming v1 opener has no is_v2/tag_size/parse_frame attributes.
    wrapped = ObjectStorageAdapter(
        client=localfs,  # type: ignore[arg-type]
        bucket_spec="bucket",
        resolve_bucket=_resolve_bucket,
        cipher=_V1OnlyCipher(
            Keyring(
                kms=MockKeyManagement(),
                aead=AesGcmAead(),
                directory=StaticKeyDirectory(KeyRef(key_id="cmk")),
            )
        ),
    )
    ranged = await wrapped.download_range(stored.key, start=10, end=130)
    assert ranged.data == data[10:131]


# ....................... #
# Branch coverage for the v2 storage range guards (tests only)


def test_short_v2_chunked_prefix_is_recognized_as_short() -> None:
    from forze.application.integrations.storage.adapter import _header_short

    assert _header_short(bytearray(b"FZEc\x02" + b"x" * 3)) is True


async def test_v2_chunked_range_guard_branches(
    localfs: LocalFsClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    from types import SimpleNamespace

    adapter = _adapter(localfs, AesGcmAead())

    async def _call(
        range_adapter: ObjectStorageAdapter,
        opener: object,
        raw_total: int,
        start: int = 0,
        end: int | None = 0,
    ) -> object:
        return await range_adapter._chunked_download_range_v2(  # type: ignore[attr-defined]
            "bucket",
            "k",
            start=start,
            end=end,
            raw_total=raw_total,
            content_type="x",
            filename="f",
            opener=opener,
            etag="e",
        )

    # frame_stride absent on a v2 opener.
    with pytest.raises(CoreException):
        await _call(
            adapter,
            SimpleNamespace(header_len=0, chunk_size=64, tag_size=16, frame_stride=None),
            100,
        )

    # Payload shorter than one final-frame floor.
    with pytest.raises(CoreException) as refused:
        await _call(
            adapter,
            SimpleNamespace(header_len=0, chunk_size=1, tag_size=16, frame_stride=18),
            5,
        )
    assert refused.value.code == "core.crypto.chunked_truncated"

    # Frames do not match the header chunk size.
    with pytest.raises(CoreException) as refused:
        await _call(
            adapter,
            SimpleNamespace(header_len=0, chunk_size=1, tag_size=16, frame_stride=18),
            24,
        )
    assert refused.value.code == "core.crypto.chunked_bad_chunk_size"

    # Final frame length disagrees with the opened plaintext length.
    async def _wrong_last(_self: object, *_args: object, **_kw: object) -> tuple[bytes, int]:
        return b"x", 99

    monkeypatch.setattr(type(adapter), "_open_chunk_at_v2", _wrong_last)
    with pytest.raises(CoreException) as refused:
        await _call(
            adapter,
            SimpleNamespace(header_len=0, chunk_size=64, tag_size=16, frame_stride=81),
            85,
        )
    assert refused.value.code == "core.crypto.chunked_bad_chunk_size"

    # Start at or past the plaintext total.
    async def _right_last(_self: object, *_args: object, **_kw: object) -> tuple[bytes, int]:
        return b"x", 22

    monkeypatch.setattr(type(adapter), "_open_chunk_at_v2", _right_last)
    with pytest.raises(CoreException):
        await _call(
            adapter,
            SimpleNamespace(header_len=0, chunk_size=64, tag_size=16, frame_stride=81),
            22,
            start=1,
        )


async def test_v2_open_chunk_at_guard_branches(
    localfs: LocalFsClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    from types import SimpleNamespace

    adapter = _adapter(localfs, AesGcmAead())
    await localfs.upload_bytes("bucket", "raw", b"x" * 100, content_type="application/octet-stream")
    etag = (await localfs.head_object("bucket", "raw")).etag

    async def _open(
        opener: object, index: int = 0, last_index: int = 0, raw_total: int = 100, stride: int = 10
    ) -> tuple[bytes, int]:
        return await adapter._open_chunk_at_v2(  # type: ignore[attr-defined]
            "bucket", "raw", opener, stride, index, last_index, raw_total, etag
        )

    # Missing parsed header.
    with pytest.raises(CoreException):
        await _open(SimpleNamespace(v2_header=None, header_len=0))

    # Index at or past the header's max_frames.
    with pytest.raises(CoreException) as refused:
        await _open(
            SimpleNamespace(
                v2_header=SimpleNamespace(max_frames=0),
                header_len=0,
            )
        )
    assert refused.value.code == "core.crypto.envelope_noncanonical"

    # Frame offset past the stored object length.
    with pytest.raises(CoreException) as refused:
        await _open(
            SimpleNamespace(
                v2_header=SimpleNamespace(max_frames=99),
                header_len=100,
            ),
            index=1,
            raw_total=50,
        )
    assert refused.value.code == "core.crypto.chunked_truncated"

    class _FakeOpener:
        def __init__(self, frame: object, frame_len: int = 5) -> None:
            self.v2_header = SimpleNamespace(max_frames=99)
            self.header_len = 0
            self._frame = frame
            self._frame_len = frame_len

        def parse_frame(self, _data: bytes, _offset: int = 0) -> tuple[object, int]:
            return self._frame, self._frame_len

        def open_frame(self, _index: int, _frame: object) -> bytes:
            return b""

    # Last stored frame is not final.
    with pytest.raises(CoreException) as refused:
        await _open(_FakeOpener(SimpleNamespace(is_final=False)), index=0, last_index=0)
    assert refused.value.code == "core.crypto.chunked_truncated"

    # A non-last frame is final.
    with pytest.raises(CoreException) as refused:
        await _open(_FakeOpener(SimpleNamespace(is_final=True)), index=0, last_index=1)
    assert refused.value.code == "core.crypto.chunked_trailing_data"

    # Trailing bytes after the final frame.
    with pytest.raises(CoreException) as refused:
        await _open(_FakeOpener(SimpleNamespace(is_final=True), frame_len=5), index=0, last_index=0)
    assert refused.value.code == "core.crypto.chunked_trailing_data"
