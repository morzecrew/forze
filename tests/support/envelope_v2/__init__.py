"""Proposed v2 envelopes: the bytes the frozen format is meant to pin.

The v2 layout is a proposal until the independent format review and the owner's ratification
(row 4). Nothing in ``src`` reads or writes these bytes yet. The generator here is clean-room:
it builds the layout from the specification with ``cryptography`` directly, so the fixtures do
not depend on a forze writer.

Each case keeps two files, mirroring ``tests/support/envelope_v1``:

- ``<case>.hex``: the envelope in hex, 64 characters a line;
- ``<case>.json``: its sidecar, holding every header field, the data key, the AAD and the
  plaintext in hex.

Run ``python -m tests.support.envelope_v2`` to reproduce the committed files.
"""

from __future__ import annotations

import hashlib
import json
import struct
import sys
from pathlib import Path
from typing import Any, Final, Literal

import attrs
from cryptography.hazmat.primitives.ciphers.aead import AESGCM, ChaCha20Poly1305

# ----------------------- #

HERE: Final = Path(__file__).parent

MAGIC_WHOLE: Final = b"FZEv"
MAGIC_CHUNKED: Final = b"FZEc"
VERSION: Final = 2

TAG_SIZE: Final = 16
NONCE_SIZE: Final = 12

MAX_HEADER: Final = 2048
MAX_KEY_NS: Final = 128
MAX_KEY_ID: Final = 512
MAX_KEY_VERSION: Final = 64
MAX_WRAPPED_DEK: Final = 1024
MAX_CHUNK_SIZE: Final = 64 << 20
MAX_FRAMES: Final = 81920
MAX_PAYLOAD: Final = 16 << 20

WRAP_PROVIDER_DEFAULT: Final = 0
WRAP_PROVIDER_CONTEXT: Final = 1

_SUITE_CODES: Final[dict[str, int]] = {
    "fzev2/aes-256-gcm": 37,
    "fzev2/chacha20-poly1305": 38,
    "fzec2/aes-256-gcm": 39,
    "fzec2/chacha20-poly1305": 40,
}
"""Proposed codes: the next four after the released catalogue's 1-36, catalogued after review."""

KEY_ID: Final = "alias/fixture-kek"
KEY_NS: Final = "aws-kms:eu-central-1"

_WRAPPED: Final = bytes(range(48))
_DATA_KEYS: Final[dict[str, bytes]] = {
    "aes-256-gcm": b"\x07" * 32,
    "chacha20-poly1305": b"\x09" * 32,
}
_PATTERN: Final = bytes(range(256))

# ----------------------- #


@attrs.define(slots=True, frozen=True, kw_only=True)
class Case:
    """One proposed v2 golden envelope: its header fields and what it seals."""

    name: str
    framing: Literal["whole", "chunked"]
    primitive: Literal["aes-256-gcm", "chacha20-poly1305"]
    plaintext: bytes
    aad: bytes
    key_ns: str = KEY_NS
    key_id: str = KEY_ID
    key_version: str | None = "3"
    wrap: int = WRAP_PROVIDER_DEFAULT
    wrapped_dek: bytes = _WRAPPED
    chunk_size: int | None = None

    @property
    def suite(self) -> str:
        prefix = "fzev2" if self.framing == "whole" else "fzec2"
        return f"{prefix}/{self.primitive}"

    @property
    def suite_code(self) -> int:
        return _SUITE_CODES[self.suite]

    @property
    def data_key(self) -> bytes:
        return _DATA_KEYS[self.primitive]

    @property
    def nonce(self) -> bytes:
        return _deterministic("nonce", self.name, NONCE_SIZE)

    @property
    def stream_nonce(self) -> bytes:
        return _deterministic("stream", self.name, NONCE_SIZE)


def _deterministic(domain: str, name: str, size: int) -> bytes:
    material = b"forze.fixture.v2|" + domain.encode() + b"|" + name.encode()
    return hashlib.sha256(material).digest()[:size]


def _max_header_case(
    name: str, *, framing: Literal["whole", "chunked"], chunk_size: int | None
) -> Case:
    return Case(
        name=name,
        framing=framing,
        primitive="aes-256-gcm",
        plaintext=b"a value under a maximum-size header",
        aad=b"forze.fixture|max-header",
        key_ns="n" * MAX_KEY_NS,
        key_id="k" * MAX_KEY_ID,
        key_version="v" * MAX_KEY_VERSION,
        wrapped_dek=bytes((i * 7 + 3) % 256 for i in range(MAX_WRAPPED_DEK)),
        chunk_size=chunk_size,
    )


CASES: Final[tuple[Case, ...]] = (
    # Whole value, both AEADs, with and without a key version.
    Case(
        name="fzev2-aes-256-gcm",
        framing="whole",
        primitive="aes-256-gcm",
        plaintext=b"a value sealed whole",
        aad=b"forze.fixture|tenant=none|id=1",
    ),
    Case(
        name="fzev2-aes-256-gcm-no-key-version",
        framing="whole",
        primitive="aes-256-gcm",
        key_version=None,
        plaintext=b"a value sealed whole",
        aad=b"forze.fixture|tenant=none|id=2",
    ),
    Case(
        name="fzev2-chacha20-poly1305",
        framing="whole",
        primitive="chacha20-poly1305",
        plaintext=b"a value sealed whole",
        aad=b"forze.fixture|tenant=none|id=3",
    ),
    Case(
        name="fzev2-chacha20-poly1305-no-key-version",
        framing="whole",
        primitive="chacha20-poly1305",
        key_version=None,
        plaintext=b"a value sealed whole",
        aad=b"forze.fixture|tenant=none|id=4",
    ),
    Case(
        name="fzev2-aes-256-gcm-empty",
        framing="whole",
        primitive="aes-256-gcm",
        plaintext=b"",
        aad=b"",
    ),
    Case(
        name="fzev2-aes-256-gcm-64kib",
        framing="whole",
        primitive="aes-256-gcm",
        plaintext=_PATTERN * 256,
        aad=b"forze.fixture|tenant=none|id=6",
    ),
    _max_header_case("fzev2-aes-256-gcm-max-header", framing="whole", chunk_size=None),
    # Chunked streams, both AEADs, one frame / several / exact multiple / empty.
    Case(
        name="fzec2-aes-256-gcm-one-frame",
        framing="chunked",
        primitive="aes-256-gcm",
        plaintext=b"one short frame",
        aad=b"forze.storage|fixture|one|tenant=none",
        chunk_size=64,
    ),
    Case(
        name="fzec2-aes-256-gcm-several-frames",
        framing="chunked",
        primitive="aes-256-gcm",
        plaintext=_PATTERN[:200],
        aad=b"forze.storage|fixture|several|tenant=none",
        chunk_size=64,
    ),
    Case(
        name="fzec2-aes-256-gcm-exact-multiple",
        framing="chunked",
        primitive="aes-256-gcm",
        key_version=None,
        plaintext=_PATTERN[:192],
        aad=b"forze.storage|fixture|multiple|tenant=none",
        chunk_size=64,
    ),
    Case(
        name="fzec2-aes-256-gcm-empty",
        framing="chunked",
        primitive="aes-256-gcm",
        plaintext=b"",
        aad=b"forze.storage|fixture|empty|tenant=none",
        chunk_size=64,
    ),
    Case(
        name="fzec2-chacha20-poly1305-one-frame",
        framing="chunked",
        primitive="chacha20-poly1305",
        plaintext=b"one short frame",
        aad=b"forze.storage|fixture|chacha-one|tenant=none",
        chunk_size=64,
    ),
    Case(
        name="fzec2-chacha20-poly1305-several-frames",
        framing="chunked",
        primitive="chacha20-poly1305",
        plaintext=_PATTERN[:200],
        aad=b"forze.storage|fixture|chacha|tenant=none",
        chunk_size=64,
    ),
    Case(
        name="fzec2-chacha20-poly1305-exact-multiple",
        framing="chunked",
        primitive="chacha20-poly1305",
        key_version=None,
        plaintext=_PATTERN[:192],
        aad=b"forze.storage|fixture|chacha-multiple|tenant=none",
        chunk_size=64,
    ),
    Case(
        name="fzec2-chacha20-poly1305-empty",
        framing="chunked",
        primitive="chacha20-poly1305",
        plaintext=b"",
        aad=b"forze.storage|fixture|chacha-empty|tenant=none",
        chunk_size=64,
    ),
    _max_header_case("fzec2-aes-256-gcm-max-header", framing="chunked", chunk_size=64),
    Case(
        name="fzec2-aes-256-gcm-frame-cap",
        framing="chunked",
        primitive="aes-256-gcm",
        plaintext=_PATTERN * (MAX_FRAMES // len(_PATTERN)),
        aad=b"forze.storage|fixture|frame-cap|tenant=none",
        chunk_size=1,
    ),
)

# ----------------------- #


def _u16(value: int) -> bytes:
    return struct.pack(">H", value)


def _u32(value: int) -> bytes:
    return struct.pack(">I", value)


def _u64(value: int) -> bytes:
    return struct.pack(">Q", value)


def _field_u8(payload: bytes) -> bytes:
    return bytes([len(payload)]) + payload


def _field_u16(payload: bytes) -> bytes:
    return _u16(len(payload)) + payload


def _header_body(case: Case, *, stream_nonce: bytes | None) -> bytes:
    key_ns = case.key_ns.encode("ascii")
    key_id = case.key_id.encode("utf-8")
    key_version = b"" if case.key_version is None else case.key_version.encode("utf-8")

    parts = [
        _field_u8(key_ns),
        _field_u16(key_id),
        _field_u8(key_version),
        bytes([case.wrap]),
        _field_u16(case.wrapped_dek),
    ]

    if case.framing == "whole":
        parts.append(_field_u8(case.nonce))
    else:
        assert case.chunk_size is not None and stream_nonce is not None
        parts.append(_u32(case.chunk_size))
        parts.append(_field_u8(stream_nonce))

    return b"".join(parts)


def _prefix(case: Case, body: bytes) -> bytes:
    magic = MAGIC_WHOLE if case.framing == "whole" else MAGIC_CHUNKED
    return magic + bytes([VERSION]) + _u16(case.suite_code) + _u16(len(body)) + body


def _aead(case: Case) -> AESGCM | ChaCha20Poly1305:
    if case.primitive == "aes-256-gcm":
        return AESGCM(case.data_key)
    return ChaCha20Poly1305(case.data_key)


def _frame_nonce(stream_nonce: bytes, index: int) -> bytes:
    value = int.from_bytes(stream_nonce, "big") ^ index
    return value.to_bytes(NONCE_SIZE, "big")


def _aad_framing(prefix: bytes, caller_aad: bytes) -> bytes:
    return prefix + _u32(len(caller_aad)) + caller_aad


def encode(case: Case) -> bytes:
    """Build *case*'s proposed v2 envelope."""

    assert len(case.key_ns.encode("ascii")) <= MAX_KEY_NS
    assert len(case.key_id.encode("utf-8")) <= MAX_KEY_ID
    assert len((case.key_version or "").encode("utf-8")) <= MAX_KEY_VERSION
    assert len(case.wrapped_dek) <= MAX_WRAPPED_DEK
    assert case.wrap in (WRAP_PROVIDER_DEFAULT, WRAP_PROVIDER_CONTEXT)

    stream_nonce = case.stream_nonce if case.framing == "chunked" else None
    body = _header_body(case, stream_nonce=stream_nonce)
    assert len(body) <= MAX_HEADER

    if case.framing == "whole":
        assert len(case.plaintext) <= MAX_PAYLOAD
    else:
        assert case.chunk_size is not None
        assert 1 <= case.chunk_size <= MAX_CHUNK_SIZE
        assert max(1, -(-len(case.plaintext) // case.chunk_size)) <= MAX_FRAMES

    prefix = _prefix(case, body)
    aead = _aead(case)

    if case.framing == "whole":
        aad = _aad_framing(prefix, case.aad)
        return prefix + aead.encrypt(case.nonce, case.plaintext, aad)

    assert case.chunk_size is not None and stream_nonce is not None
    base = _aad_framing(prefix, case.aad)
    chunk_size = case.chunk_size
    chunks = [
        case.plaintext[i : i + chunk_size] for i in range(0, len(case.plaintext), chunk_size)
    ] or [b""]

    frames: list[bytes] = []
    for index, chunk in enumerate(chunks):
        is_final = index == len(chunks) - 1
        flag = 1 if is_final else 0
        aad = base + _u64(index) + bytes([flag])
        ciphertext = aead.encrypt(_frame_nonce(stream_nonce, index), chunk, aad)

        if is_final:
            frames.append(b"\x01" + _u32(len(chunk)) + ciphertext)
        else:
            assert len(chunk) == chunk_size
            frames.append(b"\x00" + ciphertext)

    return prefix + b"".join(frames)


def sidecar(case: Case) -> dict[str, Any]:
    """The sidecar :func:`write_case` commits beside *case*'s envelope."""

    body = _header_body(
        case,
        stream_nonce=case.stream_nonce if case.framing == "chunked" else None,
    )
    frame_count = (
        None
        if case.framing == "whole"
        else max(1, -(-len(case.plaintext) // (case.chunk_size or 1)))
    )

    return {
        "format": "FZEv" if case.framing == "whole" else "FZEc",
        "magic": (MAGIC_WHOLE if case.framing == "whole" else MAGIC_CHUNKED).decode("ascii"),
        "version": VERSION,
        "suite": case.suite,
        "suite_code": case.suite_code,
        "framing": case.framing,
        "key_ns": case.key_ns,
        "key_id": case.key_id,
        "key_version": case.key_version,
        "wrap": case.wrap,
        "wrapped_dek": case.wrapped_dek.hex(),
        "header_len": len(body),
        "nonce": case.nonce.hex() if case.framing == "whole" else None,
        "chunk_size": case.chunk_size,
        "stream_nonce": case.stream_nonce.hex() if case.framing == "chunked" else None,
        "frame_count": frame_count,
        "data_key": case.data_key.hex(),
        "aad": case.aad.hex(),
        "plaintext": case.plaintext.hex(),
    }


def load(case: Case) -> tuple[bytes, dict[str, Any]]:
    """The committed envelope of *case* and its sidecar."""

    blob = bytes.fromhex("".join((HERE / f"{case.name}.hex").read_text().split()))
    side = json.loads((HERE / f"{case.name}.json").read_text())

    return blob, side


def write_case(case: Case) -> None:
    """Commit *case*'s files. Run once, when a case is added; never to refresh a frozen one."""

    hexed = encode(case).hex()
    lines = [hexed[i : i + 64] for i in range(0, len(hexed), 64)]
    (HERE / f"{case.name}.hex").write_text("\n".join(lines) + "\n")
    (HERE / f"{case.name}.json").write_text(json.dumps(sidecar(case), indent=2) + "\n")


def main() -> None:
    for case in CASES:
        write_case(case)

    sys.stdout.write(f"wrote {len(CASES)} proposed v2 fixtures under {HERE}\n")


if __name__ == "__main__":
    main()
