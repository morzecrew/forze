"""The golden v1 envelopes: every build parses them, opens them and writes them byte for byte.

The files under ``tests/support/envelope_v1`` were written by the keyring before suite dispatch
existed. They never change: a test here that fails is a change to what forze stores.
"""

from __future__ import annotations

import math
from collections.abc import AsyncIterator

import pytest

from forze.base.crypto import (
    ChunkFrame,
    open_chunk,
    pack_chunked_header,
    pack_envelope,
    parse_frame,
    unpack_chunked_header,
    unpack_envelope,
)
from tests.support.envelope_v1 import CASES, KEY_ID, Case, keyring, load, sidecar, write

# ----------------------- #

_WHOLE = [case for case in CASES if case.framing == "whole"]
_CHUNKED = [case for case in CASES if case.framing == "chunked"]


def _ids(cases: list[Case] | tuple[Case, ...]) -> list[str]:
    return [case.name for case in cases]


def _frames(blob: bytes) -> list[ChunkFrame]:
    _, offset = unpack_chunked_header(blob)
    frames: list[ChunkFrame] = []

    while offset < len(blob):
        frame, offset = parse_frame(blob, offset)
        frames.append(frame)

    return frames


async def _one(blob: bytes) -> AsyncIterator[bytes]:
    yield blob


# ....................... #


@pytest.mark.parametrize("case", CASES, ids=_ids(CASES))
def test_a_sidecar_describes_the_case_it_was_written_from(case: Case) -> None:
    _, side = load(case)

    assert side == sidecar(case)


@pytest.mark.parametrize("case", _WHOLE, ids=_ids(_WHOLE))
def test_a_whole_value_repacks_byte_for_byte(case: Case) -> None:
    blob, side = load(case)
    envelope = unpack_envelope(blob)

    assert pack_envelope(envelope) == blob
    assert (envelope.alg, envelope.key_id, envelope.key_version) == (
        case.alg,
        KEY_ID,
        case.key_version,
    )
    assert envelope.wrapped_dek.hex() == side["wrapped_dek"]


@pytest.mark.parametrize("case", _CHUNKED, ids=_ids(_CHUNKED))
def test_a_stream_s_header_repacks_and_its_frames_end_at_the_one_final_frame(case: Case) -> None:
    blob, side = load(case)
    header, header_len = unpack_chunked_header(blob)
    frames = _frames(blob)
    expected = max(1, math.ceil(len(case.plaintext) / (case.chunk_size or 1)))

    assert pack_chunked_header(header) == blob[:header_len]
    assert (header.alg, header.key_id, header.key_version, header.chunk_size) == (
        case.alg,
        KEY_ID,
        case.key_version,
        case.chunk_size,
    )
    assert header.wrapped_dek.hex() == side["wrapped_dek"]
    assert [frame.is_final for frame in frames] == [False] * (expected - 1) + [True]


@pytest.mark.parametrize("case", CASES, ids=_ids(CASES))
def test_a_fixture_opens_under_its_sidecar_s_data_key(case: Case) -> None:
    blob, side = load(case)
    key, aad = bytes.fromhex(side["data_key"]), bytes.fromhex(side["aad"])

    if case.framing == "whole":
        envelope = unpack_envelope(blob)
        opened = case.aead().open(
            key=key, nonce=envelope.nonce, ciphertext=envelope.ciphertext, aad=aad
        )

    else:
        opened = b"".join(
            open_chunk(case.aead(), key=key, base_aad=aad, index=index, frame=frame)
            for index, frame in enumerate(_frames(blob))
        )

    assert opened == bytes.fromhex(side["plaintext"]) == case.plaintext


@pytest.mark.parametrize("case", _WHOLE, ids=_ids(_WHOLE))
async def test_the_keyring_opens_a_whole_value_on_every_path(case: Case) -> None:
    blob, _ = load(case)
    ring = keyring(case)

    assert await ring.decrypt(blob, aad=case.aad) == case.plaintext
    assert await ring.decrypt_unscoped(blob, aad=case.aad) == case.plaintext

    reader = keyring(case)
    await reader.ensure_unwrapped([unpack_envelope(blob)])

    assert reader.decrypt_sync(blob, aad=case.aad) == case.plaintext
    frozen = reader.freeze_decryptor([unpack_envelope(blob)])
    assert frozen.decrypt_sync(blob, aad=case.aad) == case.plaintext


@pytest.mark.parametrize("case", _CHUNKED, ids=_ids(_CHUNKED))
async def test_the_keyring_opens_a_stream_whole_and_frame_by_frame(case: Case) -> None:
    blob, _ = load(case)
    ring = keyring(case)
    out = bytearray()

    async for piece in ring.decrypt_stream(_one(blob), aad=case.aad):
        out += piece

    opener = await ring.open_chunked_stream(blob, aad=case.aad)
    frames = _frames(blob)

    assert bytes(out) == case.plaintext
    assert opener.chunk_size == case.chunk_size
    assert b"".join(opener.open_frame(i, frame) for i, frame in enumerate(frames)) == (
        case.plaintext
    )


@pytest.mark.parametrize("case", CASES, ids=_ids(CASES))
async def test_the_keyring_writes_a_fixture_byte_for_byte(case: Case) -> None:
    blob, _ = load(case)

    assert await write(case) == blob
