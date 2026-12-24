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
