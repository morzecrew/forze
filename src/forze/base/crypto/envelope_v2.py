"""Envelope v2: authenticated fixed-order headers and strict chunk framing.

The v2 layout keeps the ``FZEv`` / ``FZEc`` magics and writes version byte 2. Its header is
a fixed-order, length-prefixed body behind a ``u16`` ``header_len``; every byte before the
payload is authenticated, with the caller's AAD as one length-framed field. A v2 stream's
frames are fixed-length non-final frames with a derived nonce and one final frame carrying its
plaintext length.
"""

from __future__ import annotations

import struct
from collections.abc import Iterator
from enum import IntEnum
from typing import Final, final

import attrs

from ..exceptions import exc
from ..primitives.entropy_source import current_secret_entropy
from .aead import Aead
from .suites import SuiteDescriptor, SuiteId, suite_by_code

# ----------------------- #

V2_VERSION: Final = 2
MAGIC_WHOLE: Final = b"FZEv"
MAGIC_CHUNKED: Final = b"FZEc"

_FLAG_MORE: Final = 0x00
_FLAG_FINAL: Final = 0x01


class WrapScheme(IntEnum):
    """How a data key was wrapped, as the v2 header's ``wrap`` byte records it."""

    PROVIDER_DEFAULT = 0
    PROVIDER_CONTEXT = 1


PROVIDER_DEFAULT: Final = WrapScheme.PROVIDER_DEFAULT
PROVIDER_CONTEXT: Final = WrapScheme.PROVIDER_CONTEXT

# ----------------------- #


def noncanonical(summary: str) -> Exception:
    return exc.validation(summary, code="core.crypto.envelope_noncanonical")


def truncated(summary: str, *, chunked: bool = False) -> Exception:
    return exc.validation(
        summary,
        code="core.crypto.chunked_truncated" if chunked else "core.crypto.envelope_truncated",
    )


def _bad_encoding(summary: str, *, chunked: bool = False) -> Exception:
    return exc.validation(
        summary,
        code="core.crypto.chunked_bad_encoding" if chunked else "core.crypto.envelope_bad_encoding",
    )


def _field_too_large(summary: str) -> Exception:
    return exc.validation(summary, code="core.crypto.envelope_field_too_large")


def _u16(value: int) -> bytes:
    return struct.pack(">H", value)


def _u32(value: int) -> bytes:
    return struct.pack(">I", value)


def _u64(value: int) -> bytes:
    return struct.pack(">Q", value)


def _var_u8(payload: bytes) -> bytes:
    return bytes([len(payload)]) + payload


def _var_u16(payload: bytes) -> bytes:
    return _u16(len(payload)) + payload


def fresh_nonce(size: int) -> bytes:
    """A fresh random nonce from the secret-entropy seam."""

    return current_secret_entropy().secret_bytes(size)


def _wrap_byte(wrap: WrapScheme | int) -> int:
    try:
        value = WrapScheme(int(wrap))
    except (TypeError, ValueError):
        raise noncanonical("Envelope wrap code is not 0 or 1") from None

    return int(value)


def _encode_text(
    text: str | None,
    *,
    name: str,
    limit: int,
    encoding: str,
    chunked: bool,
) -> bytes:
    try:
        raw = ("" if text is None else text).encode(encoding)
    except UnicodeEncodeError:
        raise _bad_encoding(
            f"Envelope field {name} is not valid {encoding}", chunked=chunked
        ) from None

    if len(raw) > limit:
        raise noncanonical(f"Envelope field {name} exceeds its bound {limit}")

    return raw


def _take(
    blob: bytes,
    offset: int,
    width: int,
    end: int,
    *,
    chunked: bool,
    field: str,
) -> tuple[bytes, int]:
    if offset + width > end:
        raise truncated(
            f"Truncated {'chunked ' if chunked else ''}envelope header: {field}", chunked=chunked
        )

    length = blob[offset] if width == 1 else struct.unpack_from(">H", blob, offset)[0]
    start = offset + width

    if start + length > end:
        raise truncated(
            f"Truncated {'chunked ' if chunked else ''}envelope field: {field}", chunked=chunked
        )

    return blob[start : start + length], start + length


def _prefix(magic: bytes, descriptor: SuiteDescriptor, body: bytes) -> bytes:
    if len(body) > descriptor.limits["max_header"]:
        raise noncanonical("Envelope header exceeds the suite's max_header")

    return magic + bytes([V2_VERSION]) + _u16(descriptor.code) + _u16(len(body)) + body


# ....................... #


def whole_aad(header: bytes, caller_aad: bytes) -> bytes:
    """The v2 whole-value associated data: header bytes then the length-framed caller AAD."""

    if len(caller_aad) > 0xFFFFFFFF:
        raise _field_too_large("Caller AAD exceeds the u32 framing length")

    return header + _u32(len(caller_aad)) + caller_aad


def pack_whole_header(
    descriptor: SuiteDescriptor,
    *,
    key_namespace: str,
    key_id: str,
    key_version: str | None,
    wrap: WrapScheme | int = PROVIDER_DEFAULT,
    wrapped_dek: bytes,
    nonce: bytes,
) -> bytes:
    """Build the v2 whole-value prefix and header (every byte before the ciphertext)."""

    limits = descriptor.limits
    key_ns_raw = _encode_text(
        key_namespace, name="key_ns", limit=limits["key_ns"], encoding="ascii", chunked=False
    )
    key_id_raw = _encode_text(
        key_id, name="key_id", limit=limits["key_id"], encoding="utf-8", chunked=False
    )
    key_version_raw = _encode_text(
        key_version,
        name="key_version",
        limit=limits["key_version"],
        encoding="utf-8",
        chunked=False,
    )

    if len(wrapped_dek) > limits["wrapped_dek"]:
        raise noncanonical("Wrapped data key exceeds the suite's wrapped_dek bound")

    nonce_size = int(descriptor.parameters["nonce"])

    if len(nonce) != nonce_size:
        raise noncanonical(f"Nonce must be {nonce_size} bytes")

    body = b"".join(
        (
            _var_u8(key_ns_raw),
            _var_u16(key_id_raw),
            _var_u8(key_version_raw),
            bytes([_wrap_byte(wrap)]),
            _var_u16(wrapped_dek),
            _var_u8(nonce),
        )
    )

    return _prefix(MAGIC_WHOLE, descriptor, body)


def parse_whole_fields(blob: bytes) -> dict[str, object]:
    """Parse a v2 whole-value envelope's header; return its fields and associated prefix."""

    size = len(blob)

    if size < 5:
        raise truncated("Truncated envelope: missing header")

    if blob[:4] != MAGIC_WHOLE:
        raise exc.validation(
            "Not a Forze envelope (missing magic marker)",
            code="core.crypto.envelope_bad_magic",
        )

    if blob[4] != V2_VERSION:
        raise exc.validation(
            f"Unsupported envelope scheme version {blob[4]}",
            code="core.crypto.envelope_unsupported_scheme",
            details={"scheme": blob[4], "supported": V2_VERSION},
        )

    if size < 9:
        raise truncated("Truncated envelope: missing v2 prefix")

    code = struct.unpack_from(">H", blob, 5)[0]
    header_len = struct.unpack_from(">H", blob, 7)[0]
    descriptor = suite_by_code(code, encoding="fzev2")

    if header_len > descriptor.limits["max_header"]:
        raise noncanonical("Envelope header exceeds the suite's max_header")

    end = 9 + header_len

    if size < end:
        raise truncated("Truncated envelope: header runs past end of buffer")

    pos = 9
    key_ns_raw, pos = _take(blob, pos, 1, end, chunked=False, field="key_ns")
    key_id_raw, pos = _take(blob, pos, 2, end, chunked=False, field="key_id")
    key_version_raw, pos = _take(blob, pos, 1, end, chunked=False, field="key_version")

    if pos >= end:
        raise truncated("Truncated envelope: missing wrap code")

    wrap_raw = blob[pos]
    pos += 1
    wrapped_dek, pos = _take(blob, pos, 2, end, chunked=False, field="wrapped_dek")
    nonce, pos = _take(blob, pos, 1, end, chunked=False, field="nonce")

    if pos != end:
        raise noncanonical("Envelope header carries leftover bytes")

    if len(key_ns_raw) > descriptor.limits["key_ns"]:
        raise noncanonical("Envelope field key_ns exceeds its bound")

    if len(key_id_raw) > descriptor.limits["key_id"]:
        raise noncanonical("Envelope field key_id exceeds its bound")

    if len(key_version_raw) > descriptor.limits["key_version"]:
        raise noncanonical("Envelope field key_version exceeds its bound")

    if len(wrapped_dek) > descriptor.limits["wrapped_dek"]:
        raise noncanonical("Envelope field wrapped_dek exceeds its bound")

    nonce_size = int(descriptor.parameters["nonce"])

    if len(nonce) != nonce_size:
        raise noncanonical(f"Envelope nonce must be {nonce_size} bytes")

    try:
        key_namespace = key_ns_raw.decode("ascii")
        key_id = key_id_raw.decode("utf-8")
        key_version = key_version_raw.decode("utf-8") or None
    except UnicodeDecodeError:
        raise _bad_encoding("Malformed envelope: text field is not valid encoding") from None

    wrap = _wrap_byte(wrap_raw)
    max_ciphertext = int(descriptor.limits["max_payload"]) + int(descriptor.parameters["tag"])

    if len(blob) - end > max_ciphertext:
        raise noncanonical("Envelope payload exceeds the suite's max_payload")

    ciphertext = blob[end:]

    return {
        "descriptor": descriptor,
        "key_namespace": key_namespace,
        "key_id": key_id,
        "key_version": key_version,
        "wrap": WrapScheme(wrap),
        "wrapped_dek": wrapped_dek,
        "nonce": nonce,
        "associated_prefix": blob[:end],
        "ciphertext": ciphertext,
    }


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class ChunkedHeaderV2:
    """A parsed or built v2 chunked header."""

    suite: SuiteId
    key_namespace: str
    key_id: str
    key_version: str | None
    wrap: WrapScheme
    wrapped_dek: bytes
    chunk_size: int
    stream_nonce: bytes
    header_len: int
    associated_prefix: bytes
    tag_size: int
    max_frames: int


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class ChunkFrameV2:
    """One v2 frame: its terminator flag, final plaintext length, and ciphertext."""

    is_final: bool
    plaintext_len: int | None
    ciphertext: bytes = attrs.field(repr=False)


def _header_limit(descriptor: SuiteDescriptor, max_chunk_size: int | None) -> int:
    limit = int(descriptor.limits["max_chunk_size"])

    if max_chunk_size is not None and max_chunk_size < limit:
        return max_chunk_size

    return limit


def _parse_header(
    blob: bytes,
    *,
    max_chunk_size: int | None,
) -> tuple[ChunkedHeaderV2, int] | None:
    size = len(blob)

    if size < 5:
        return None

    if blob[:4] != MAGIC_CHUNKED:
        raise exc.validation(
            "Not a chunked-AEAD stream (missing magic marker)",
            code="core.crypto.chunked_bad_magic",
        )

    if blob[4] != V2_VERSION:
        raise exc.validation(
            f"Unsupported chunked scheme version {blob[4]}",
            code="core.crypto.chunked_unsupported_scheme",
            details={"scheme": blob[4], "supported": V2_VERSION},
        )

    if size < 9:
        return None

    code = struct.unpack_from(">H", blob, 5)[0]
    header_len = struct.unpack_from(">H", blob, 7)[0]
    descriptor = suite_by_code(code, encoding="fzec2")

    if header_len > descriptor.limits["max_header"]:
        raise noncanonical("Chunked header exceeds the suite's max_header")

    end = 9 + header_len

    if size < end:
        return None

    pos = 9
    key_ns_raw, pos = _take(blob, pos, 1, end, chunked=True, field="key_ns")
    key_id_raw, pos = _take(blob, pos, 2, end, chunked=True, field="key_id")
    key_version_raw, pos = _take(blob, pos, 1, end, chunked=True, field="key_version")

    if pos >= end:
        raise truncated("Truncated chunked header: missing wrap code", chunked=True)

    wrap_raw = blob[pos]
    pos += 1
    wrapped_dek, pos = _take(blob, pos, 2, end, chunked=True, field="wrapped_dek")

    if pos + 4 > end:
        raise truncated("Truncated chunked header: missing chunk_size", chunked=True)

    chunk_size = struct.unpack_from(">I", blob, pos)[0]
    pos += 4
    stream_nonce, pos = _take(blob, pos, 1, end, chunked=True, field="stream_nonce")

    if pos != end:
        raise noncanonical("Chunked header carries leftover bytes")

    if len(key_ns_raw) > descriptor.limits["key_ns"]:
        raise noncanonical("Chunked header field key_ns exceeds its bound")

    if len(key_id_raw) > descriptor.limits["key_id"]:
        raise noncanonical("Chunked header field key_id exceeds its bound")

    if len(key_version_raw) > descriptor.limits["key_version"]:
        raise noncanonical("Chunked header field key_version exceeds its bound")

    if len(wrapped_dek) > descriptor.limits["wrapped_dek"]:
        raise noncanonical("Chunked header field wrapped_dek exceeds its bound")

    limit = _header_limit(descriptor, max_chunk_size)

    if chunk_size < 1 or chunk_size > limit:
        raise exc.validation(
            f"Chunk size must be in [1, {limit}], got {chunk_size}",
            code="core.crypto.chunked_bad_chunk_size",
        )

    nonce_size = int(descriptor.parameters["nonce"])

    if len(stream_nonce) != nonce_size:
        raise noncanonical(f"Chunked stream nonce must be {nonce_size} bytes")

    try:
        key_namespace = key_ns_raw.decode("ascii")
        key_id = key_id_raw.decode("utf-8")
        key_version = key_version_raw.decode("utf-8") or None
    except UnicodeDecodeError:
        raise _bad_encoding(
            "Malformed chunked header: text field is not valid encoding", chunked=True
        ) from None

    wrap = _wrap_byte(wrap_raw)

    header = ChunkedHeaderV2(
        suite=descriptor.id,
        key_namespace=key_namespace,
        key_id=key_id,
        key_version=key_version,
        wrap=WrapScheme(wrap),
        wrapped_dek=wrapped_dek,
        chunk_size=chunk_size,
        stream_nonce=stream_nonce,
        header_len=end,
        associated_prefix=blob[:end],
        tag_size=int(descriptor.parameters["tag"]),
        max_frames=int(descriptor.limits["max_frames"]),
    )

    return header, end


def parse_chunked_header_v2(
    blob: bytes,
    *,
    max_chunk_size: int | None = None,
) -> tuple[ChunkedHeaderV2, int]:
    """Parse a v2 chunked header from a buffer holding at least the header."""

    parsed = _parse_header(blob, max_chunk_size=max_chunk_size)

    if parsed is None:
        raise truncated("Truncated chunked header", chunked=True)

    return parsed


def pack_chunked_header_v2(
    descriptor: SuiteDescriptor,
    *,
    key_namespace: str,
    key_id: str,
    key_version: str | None,
    wrap: WrapScheme | int = PROVIDER_DEFAULT,
    wrapped_dek: bytes,
    chunk_size: int,
    stream_nonce: bytes,
) -> ChunkedHeaderV2:
    """Validate and build a v2 chunked header from writer inputs."""

    limits = descriptor.limits
    key_ns_raw = _encode_text(
        key_namespace, name="key_ns", limit=limits["key_ns"], encoding="ascii", chunked=True
    )
    key_id_raw = _encode_text(
        key_id, name="key_id", limit=limits["key_id"], encoding="utf-8", chunked=True
    )
    key_version_raw = _encode_text(
        key_version, name="key_version", limit=limits["key_version"], encoding="utf-8", chunked=True
    )

    if len(wrapped_dek) > limits["wrapped_dek"]:
        raise noncanonical("Wrapped data key exceeds the suite's wrapped_dek bound")

    limit = int(limits["max_chunk_size"])

    if chunk_size < 1 or chunk_size > limit:
        raise exc.validation(
            f"Chunk size must be in [1, {limit}], got {chunk_size}",
            code="core.crypto.chunked_bad_chunk_size",
        )

    nonce_size = int(descriptor.parameters["nonce"])

    if len(stream_nonce) != nonce_size:
        raise noncanonical(f"Chunked stream nonce must be {nonce_size} bytes")

    body = b"".join(
        (
            _var_u8(key_ns_raw),
            _var_u16(key_id_raw),
            _var_u8(key_version_raw),
            bytes([_wrap_byte(wrap)]),
            _var_u16(wrapped_dek),
            _u32(chunk_size),
            _var_u8(stream_nonce),
        )
    )
    prefix = _prefix(MAGIC_CHUNKED, descriptor, body)

    return ChunkedHeaderV2(
        suite=descriptor.id,
        key_namespace=key_namespace,
        key_id=key_id,
        key_version=key_version,
        wrap=WrapScheme(_wrap_byte(wrap)),
        wrapped_dek=wrapped_dek,
        chunk_size=chunk_size,
        stream_nonce=stream_nonce,
        header_len=len(prefix),
        associated_prefix=prefix,
        tag_size=int(descriptor.parameters["tag"]),
        max_frames=int(limits["max_frames"]),
    )


def chunk_frame_nonce(stream_nonce: bytes, index: int) -> bytes:
    """The frame nonce: ``stream_nonce`` XOR the zero-extended big-endian u64 index."""

    if index < 0 or index >= (1 << 64):
        raise noncanonical("Chunk frame index is outside the u64 range")

    value = int.from_bytes(stream_nonce, "big") ^ index

    return value.to_bytes(len(stream_nonce), "big")


def chunk_frame_aad(
    associated_prefix: bytes,
    caller_aad: bytes,
    *,
    index: int,
    is_final: bool,
) -> bytes:
    """The v2 frame associated data: header bytes, framed caller AAD, index and flag."""

    if len(caller_aad) > 0xFFFFFFFF:
        raise _field_too_large("Caller AAD exceeds the u32 framing length")

    return (
        associated_prefix
        + _u32(len(caller_aad))
        + caller_aad
        + _u64(index)
        + bytes([_FLAG_FINAL if is_final else _FLAG_MORE])
    )


def open_chunk_v2(
    aead: Aead,
    *,
    key: bytes,
    header: ChunkedHeaderV2,
    caller_aad: bytes,
    index: int,
    frame: ChunkFrameV2,
) -> bytes:
    """Authenticate and open one v2 frame at *index*."""

    if index < 0 or index >= header.max_frames:
        raise noncanonical("Chunk frame index is at or past the suite's max_frames")

    return aead.open(
        key=key,
        nonce=chunk_frame_nonce(header.stream_nonce, index),
        ciphertext=frame.ciphertext,
        aad=chunk_frame_aad(
            header.associated_prefix, caller_aad, index=index, is_final=frame.is_final
        ),
    )


def _frame_from(
    blob: bytes | bytearray,
    offset: int,
    header: ChunkedHeaderV2,
    *,
    complete: bool,
) -> tuple[ChunkFrameV2, int] | None:
    size = len(blob)

    if offset >= size:
        if complete:
            raise truncated("Truncated chunked frame", chunked=True)
        return None

    flag = blob[offset]

    if flag not in (_FLAG_MORE, _FLAG_FINAL):
        raise noncanonical("Chunk frame flag is not 0 or 1")

    pos = offset + 1

    if flag == _FLAG_FINAL:
        if pos + 4 > size:
            if complete:
                raise truncated("Truncated final chunk frame", chunked=True)
            return None

        plaintext_len = struct.unpack_from(">I", blob, pos)[0]

        if plaintext_len > header.chunk_size:
            raise noncanonical("Final chunk frame plaintext length exceeds chunk_size")

        pos += 4
        ciphertext_len = plaintext_len + header.tag_size
    else:
        plaintext_len = None
        ciphertext_len = header.chunk_size + header.tag_size

    end = pos + ciphertext_len

    if end > size:
        if complete:
            raise truncated("Truncated chunked frame", chunked=True)
        return None

    return (
        ChunkFrameV2(
            is_final=flag == _FLAG_FINAL,
            plaintext_len=plaintext_len,
            ciphertext=bytes(blob[pos:end]),
        ),
        end,
    )


def parse_frame_v2(
    blob: bytes | bytearray,
    offset: int = 0,
    *,
    header: ChunkedHeaderV2,
) -> tuple[ChunkFrameV2, int]:
    """Parse one complete v2 frame from *blob* at *offset*."""

    parsed = _frame_from(blob, offset, header, complete=True)

    if parsed is None:
        raise exc.internal("Chunk frame parser returned no frame for complete input")

    return parsed


@final
@attrs.define(slots=True)
class ChunkedStreamReaderV2:
    """Incremental v2 chunked parser: header then fixed-stride frames."""

    max_chunk_size: int | None = None
    _buf: bytearray = attrs.field(factory=bytearray, init=False, repr=False)
    _header: ChunkedHeaderV2 | None = attrs.field(default=None, init=False, repr=False)
    _header_taken: bool = attrs.field(default=False, init=False)

    def feed(self, data: bytes) -> None:
        self._buf.extend(data)

    def take_header(self) -> ChunkedHeaderV2 | None:
        if self._header_taken:
            raise exc.internal("Chunked header already taken from this reader")

        parsed = _parse_header(bytes(self._buf), max_chunk_size=self.max_chunk_size)

        if parsed is None:
            return None

        header, end = parsed
        del self._buf[:end]
        self._header = header
        self._header_taken = True

        return header

    def take_frames(self) -> Iterator[ChunkFrameV2]:
        header = self._header

        if header is None:
            return

        while True:
            parsed = _frame_from(self._buf, 0, header, complete=False)

            if parsed is None:
                return

            frame, end = parsed
            del self._buf[:end]
            yield frame

    def has_buffered_bytes(self) -> bool:
        return len(self._buf) > 0
