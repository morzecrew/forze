"""The proposed v2 fixtures: inventory, sidecars, layout and clean-room open.

Nothing in ``src`` reads or writes v2 yet (row 4). These tests pin the proposal and prove the
committed bytes reproduce from the generator and open under the sidecar's data key and AAD.
"""

from __future__ import annotations

import struct
from typing import Any

import pytest
from cryptography.hazmat.primitives.ciphers.aead import AESGCM, ChaCha20Poly1305

from tests.support.envelope_v2 import (
    CASES,
    MAX_CHUNK_SIZE,
    MAX_FRAMES,
    MAX_HEADER,
    MAX_KEY_ID,
    MAX_KEY_NS,
    MAX_KEY_VERSION,
    MAX_WRAPPED_DEK,
    NONCE_SIZE,
    TAG_SIZE,
    VERSION,
    Case,
    encode,
    load,
    sidecar,
)

pytestmark = pytest.mark.unit

# ----------------------- #

_CASES = CASES
_IDS = [case.name for case in CASES]


def _u16(blob: bytes, offset: int) -> tuple[int, int]:
    return struct.unpack_from(">H", blob, offset)[0], offset + 2


def _u32(blob: bytes, offset: int) -> tuple[int, int]:
    return struct.unpack_from(">I", blob, offset)[0], offset + 4


def _u64(blob: bytes, offset: int) -> tuple[int, int]:
    return struct.unpack_from(">Q", blob, offset)[0], offset + 8


def _var(blob: bytes, offset: int, width: int) -> tuple[bytes, int]:
    length = blob[offset] if width == 1 else struct.unpack_from(">H", blob, offset)[0]
    start = offset + width
    return blob[start : start + length], start + length


def _header(blob: bytes) -> tuple[dict[str, Any], int]:
    """Parse a proposed v2 prefix and header body; return the fields and the body end."""

    assert blob[:4] in (b"FZEv", b"FZEc")
    assert blob[4] == VERSION

    code, pos = _u16(blob, 5)
    header_len, pos = _u16(blob, 7)
    assert header_len <= MAX_HEADER
    body_end = pos + header_len
    assert body_end <= len(blob)

    key_ns, pos = _var(blob, pos, 1)
    key_id, pos = _var(blob, pos, 2)
    key_version, pos = _var(blob, pos, 1)
    wrap = blob[pos]
    pos += 1
    wrapped_dek, pos = _var(blob, pos, 2)

    fields: dict[str, Any] = {
        "magic": blob[:4].decode("ascii"),
        "suite_code": code,
        "header_len": header_len,
        "key_ns": key_ns.decode("ascii"),
        "key_id": key_id.decode("utf-8"),
        "key_version": key_version.decode("utf-8") or None,
        "wrap": wrap,
        "wrapped_dek": wrapped_dek.hex(),
    }

    if blob[:4] == b"FZEv":
        nonce, pos = _var(blob, pos, 1)
        assert len(nonce) == NONCE_SIZE
        fields["nonce"] = nonce.hex()
    else:
        chunk_size, pos = _u32(blob, pos)
        stream_nonce, pos = _var(blob, pos, 1)
        assert len(stream_nonce) == NONCE_SIZE
        assert 1 <= chunk_size <= MAX_CHUNK_SIZE
        fields["chunk_size"] = chunk_size
        fields["stream_nonce"] = stream_nonce.hex()

    assert pos == body_end
    return fields, body_end


def _aead(case: Case) -> AESGCM | ChaCha20Poly1305:
    key = case.data_key
    return AESGCM(key) if case.primitive == "aes-256-gcm" else ChaCha20Poly1305(key)


def _frame_nonce(stream_nonce: bytes, index: int) -> bytes:
    return (int.from_bytes(stream_nonce, "big") ^ index).to_bytes(NONCE_SIZE, "big")


# ....................... #


def test_the_inventory_covers_design_six_s_v2_list() -> None:
    names = set(_IDS)

    assert len(names) == len(_IDS) == 17
    assert {"fzev2/aes-256-gcm", "fzev2/chacha20-poly1305"} <= {c.suite for c in CASES}
    assert {"fzec2/aes-256-gcm", "fzec2/chacha20-poly1305"} <= {c.suite for c in CASES}
    assert {c.framing for c in CASES} == {"whole", "chunked"}
    assert {"fzev2-aes-256-gcm", "fzev2-chacha20-poly1305"} <= names
    assert {"fzev2-aes-256-gcm-no-key-version", "fzev2-chacha20-poly1305-no-key-version"} <= names
    assert {"fzev2-aes-256-gcm-empty", "fzev2-aes-256-gcm-64kib"} <= names
    assert {
        "fzec2-aes-256-gcm-one-frame",
        "fzec2-aes-256-gcm-several-frames",
        "fzec2-aes-256-gcm-exact-multiple",
        "fzec2-aes-256-gcm-empty",
        "fzec2-chacha20-poly1305-one-frame",
        "fzec2-chacha20-poly1305-several-frames",
        "fzec2-chacha20-poly1305-exact-multiple",
        "fzec2-chacha20-poly1305-empty",
    } <= names
    assert "fzev2-aes-256-gcm-max-header" in names
    assert "fzec2-aes-256-gcm-max-header" in names
    assert "fzec2-aes-256-gcm-frame-cap" in names


@pytest.mark.parametrize("case", _CASES, ids=_IDS)
def test_a_sidecar_describes_the_case_it_was_written_from(case: Case) -> None:
    _, side = load(case)

    assert side == sidecar(case)
    assert bytes.fromhex(side["data_key"]) == case.data_key
    assert bytes.fromhex(side["aad"]) == case.aad
    assert bytes.fromhex(side["plaintext"]) == case.plaintext


@pytest.mark.parametrize("case", _CASES, ids=_IDS)
def test_the_generator_reproduces_the_committed_bytes(case: Case) -> None:
    blob, _ = load(case)

    assert encode(case) == blob


@pytest.mark.parametrize("case", _CASES, ids=_IDS)
def test_a_committed_fixture_parses_to_its_sidecar_and_respects_the_bounds(case: Case) -> None:
    blob, side = load(case)
    fields, body_end = _header(blob)

    expected = {
        key: side[key]
        for key in (
            "magic",
            "suite_code",
            "header_len",
            "key_ns",
            "key_id",
            "key_version",
            "wrap",
            "wrapped_dek",
            "nonce",
            "chunk_size",
            "stream_nonce",
        )
        if key in fields
    }

    assert fields == expected
    assert len(fields["key_ns"].encode("ascii")) <= MAX_KEY_NS
    assert len(fields["key_id"].encode("utf-8")) <= MAX_KEY_ID
    assert len((fields["key_version"] or "").encode("utf-8")) <= MAX_KEY_VERSION
    assert len(fields["wrapped_dek"]) // 2 <= MAX_WRAPPED_DEK
    assert fields["wrap"] in (0, 1)
    assert body_end < len(blob)


@pytest.mark.parametrize("case", _CASES, ids=_IDS)
def test_a_committed_fixture_opens_under_its_sidecar(case: Case) -> None:
    blob, side = load(case)
    fields, body_end = _header(blob)
    prefix = blob[:body_end]
    aad = bytes.fromhex(side["aad"])
    data_key = bytes.fromhex(side["data_key"])
    aead = AESGCM(data_key) if case.primitive == "aes-256-gcm" else ChaCha20Poly1305(data_key)
    base = prefix + struct.pack(">I", len(aad)) + aad

    if case.framing == "whole":
        nonce = bytes.fromhex(fields["nonce"])
        plaintext = aead.decrypt(nonce, blob[body_end:], base)
    else:
        chunk_size = fields["chunk_size"]
        stream_nonce = bytes.fromhex(fields["stream_nonce"])
        pos = body_end
        frames: list[bytes] = []
        final_seen = False

        while pos < len(blob):
            assert not final_seen, "a frame follows the final one"
            flag = blob[pos]
            pos += 1
            index = len(frames)

            if flag == 0:
                ct_len = chunk_size + TAG_SIZE
                ciphertext = blob[pos : pos + ct_len]
                assert len(ciphertext) == ct_len
                pos += ct_len
                plain_len = chunk_size
            else:
                assert flag == 1
                (plain_len,) = struct.unpack_from(">I", blob, pos)
                pos += 4
                assert plain_len <= chunk_size
                ct_len = plain_len + TAG_SIZE
                ciphertext = blob[pos : pos + ct_len]
                assert len(ciphertext) == ct_len
                pos += ct_len
                final_seen = True

            frame_aad = base + struct.pack(">Q", index) + bytes([flag])
            frames.append(aead.decrypt(_frame_nonce(stream_nonce, index), ciphertext, frame_aad))
            assert len(frames[-1]) == plain_len

        assert final_seen
        assert len(frames) == side["frame_count"]
        plaintext = b"".join(frames)

    assert plaintext == bytes.fromhex(side["plaintext"]) == case.plaintext


def test_the_two_max_header_fixtures_fill_every_variable_field_to_its_bound() -> None:
    for name in ("fzev2-aes-256-gcm-max-header", "fzec2-aes-256-gcm-max-header"):
        case = next(c for c in _CASES if c.name == name)
        blob, side = load(case)
        fields, _ = _header(blob)

        assert len(fields["key_ns"]) == MAX_KEY_NS
        assert len(fields["key_id"]) == MAX_KEY_ID
        assert len(fields["key_version"]) == MAX_KEY_VERSION
        assert len(bytes.fromhex(fields["wrapped_dek"])) == MAX_WRAPPED_DEK
        assert side["header_len"] <= MAX_HEADER


def test_the_frame_cap_fixture_reaches_but_does_not_pass_the_frame_cap() -> None:
    case = next(c for c in _CASES if c.name == "fzec2-aes-256-gcm-frame-cap")
    _, side = load(case)

    assert side["frame_count"] == MAX_FRAMES
    assert side["chunk_size"] == 1
