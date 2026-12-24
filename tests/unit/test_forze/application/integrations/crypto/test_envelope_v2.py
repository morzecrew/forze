"""RFC 0104 P2: the frozen envelope v2 reader, writer, refusals and dispatch."""

from __future__ import annotations

import struct
from collections.abc import AsyncIterator
from typing import Any

import attrs
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from forze.application.contracts.crypto import (
    COMPATIBLE,
    CRYPTO_READER_GENERATION,
    AesGcmAead,
    ChaCha20Poly1305Aead,
    CryptoPolicy,
    DataKey,
    EnvelopeCipher,
    KeyRef,
    StaticKeyDirectory,
    parse_envelope,
)
from forze.application.execution import CryptoDepsModule
from forze.application.integrations.crypto import Keyring
from forze.base.crypto import (
    SUITE_CATALOGUE,
    ChunkedStreamReader,
    bind_aead,
    open_chunk_v2,
    parse_chunked_header_v2,
    parse_frame_v2,
    unpack_chunked_header,
    unpack_envelope,
)
from forze.base.exceptions import CoreException, ExceptionKind
from forze_mock import MockKeyManagement
from tests.support.envelope_v1 import CASES as V1_CASES
from tests.support.envelope_v1 import load as load_v1
from tests.support.envelope_v1 import write as write_v1
from tests.support.envelope_v2 import CASES as V2_CASES
from tests.support.envelope_v2 import Case as V2Case
from tests.support.envelope_v2 import load as load_v2

pytestmark = pytest.mark.unit

# ----------------------- #

_V1_AES = frozenset({"fzev1/aes-256-gcm", "fzec1/aes-256-gcm"})
_V1_CHACHA = frozenset({"fzev1/chacha20-poly1305", "fzec1/chacha20-poly1305"})
_V2_AES = frozenset({"fzev2/aes-256-gcm", "fzec2/aes-256-gcm"})
_V2_CHACHA = frozenset({"fzev2/chacha20-poly1305", "fzec2/chacha20-poly1305"})


def _policy(issue: frozenset[str], read: frozenset[str]) -> CryptoPolicy:
    return CryptoPolicy(name="test", suites={"issue": issue, "read": read}, mode="report")


def _ring(
    aead: Any = None,
    *,
    kms: Any = None,
    policy: CryptoPolicy | None = None,
    min_reader_generation: int = 2,
    **kw: Any,
) -> Keyring:
    return Keyring(
        kms=kms if kms is not None else MockKeyManagement(),
        aead=aead if aead is not None else AesGcmAead(),
        directory=kw.pop("directory", None) or StaticKeyDirectory(KeyRef(key_id="cmk")),
        policy=policy,
        min_reader_generation=min_reader_generation,
        **kw,
    )


async def _one(data: bytes) -> AsyncIterator[bytes]:
    yield data


async def _drain(source: AsyncIterator[bytes]) -> bytes:
    out = bytearray()
    async for piece in source:
        out += piece
    return bytes(out)


def _code(error: pytest.ExceptionInfo[CoreException]) -> str | None:
    return error.value.code


@attrs.define(slots=True)
class _FixtureKms:
    key: bytes

    async def generate_data_key(self, key_ref: KeyRef) -> DataKey:
        raise AssertionError("fixtures are only unwrapped")

    async def unwrap_data_key(self, *, wrapped: bytes, key_ref: KeyRef) -> bytes:
        return self.key


@attrs.define(slots=True)
class _CountingKms:
    keys: list[bytes] = attrs.field(factory=list)
    wrapped: list[bytes] = attrs.field(factory=list)
    generate_calls: int = 0

    async def generate_data_key(self, key_ref: KeyRef) -> DataKey:
        self.generate_calls += 1
        plaintext = bytes([self.generate_calls]) * 32
        wrapped = b"w" * 16 + self.generate_calls.to_bytes(2, "big")
        self.keys.append(plaintext)
        self.wrapped.append(wrapped)
        return DataKey(
            plaintext=plaintext,
            wrapped=wrapped,
            key_id=key_ref.key_id,
            key_version=key_ref.version,
        )

    async def unwrap_data_key(self, *, wrapped: bytes, key_ref: KeyRef) -> bytes:
        idx = int.from_bytes(wrapped[-2:], "big")
        return bytes([idx]) * 32


@attrs.define(slots=True)
class _FixedWrappedKms:
    wrapped_size: int = 130

    async def generate_data_key(self, key_ref: KeyRef) -> DataKey:
        return DataKey(
            plaintext=b"\x05" * 32,
            wrapped=b"w" * self.wrapped_size,
            key_id=key_ref.key_id,
            key_version=key_ref.version,
        )

    async def unwrap_data_key(self, *, wrapped: bytes, key_ref: KeyRef) -> bytes:
        return b"\x05" * 32


@attrs.define(slots=True)
class _OpenLog:
    inner: Any
    log: list[str]

    @property
    def algorithm(self) -> str:
        return self.inner.algorithm

    def seal(
        self,
        *,
        key: bytes,
        plaintext: bytes,
        aad: bytes = b"",
        nonce: bytes | None = None,
    ) -> tuple[bytes, bytes]:
        return self.inner.seal(key=key, plaintext=plaintext, aad=aad, nonce=nonce)

    def open(self, *, key: bytes, nonce: bytes, ciphertext: bytes, aad: bytes = b"") -> bytes:
        self.log.append(self.inner.algorithm)
        return self.inner.open(key=key, nonce=nonce, ciphertext=ciphertext, aad=aad)


# ....................... #


def test_the_four_v2_descriptors_are_catalogued_as_generation_two() -> None:
    expected = {
        37: ("fzev2/aes-256-gcm", "fzev2", "whole", "aes-256-gcm"),
        38: ("fzev2/chacha20-poly1305", "fzev2", "whole", "chacha20-poly1305"),
        39: ("fzec2/aes-256-gcm", "fzec2", "chunked", "aes-256-gcm"),
        40: ("fzec2/chacha20-poly1305", "fzec2", "chunked", "chacha20-poly1305"),
    }
    assert CRYPTO_READER_GENERATION == 2

    for code, (suite_id, encoding, framing, primitive) in expected.items():
        descriptor = SUITE_CATALOGUE[suite_id]
        assert descriptor.code == code
        assert descriptor.encoding == encoding
        assert descriptor.framing == framing
        assert descriptor.primitive == primitive
        assert descriptor.reader_generation == 2
        assert descriptor.limits["max_header"] == 2048
        assert descriptor.limits["wrapped_dek"] == 1024
        assert "header_authenticated" in {str(p) for p in descriptor.properties}


@pytest.mark.parametrize(
    "case", [c for c in V2_CASES if c.framing == "whole"], ids=lambda c: c.name
)
async def test_every_v2_whole_fixture_opens_and_carries_its_fields(case: V2Case) -> None:
    blob, side = load_v2(case)
    parsed = parse_envelope(blob)

    assert parsed.suite == case.suite
    assert parsed.key_namespace == side["key_ns"]
    assert parsed.key_id == side["key_id"]
    assert parsed.key_version == side["key_version"]
    assert int(parsed.wrap) == side["wrap"] == 0
    assert parsed.associated_prefix == blob[: len(blob) - len(parsed.ciphertext)]
    assert parsed.nonce.hex() == side["nonce"]

    all_suites = _V1_AES | _V1_CHACHA | _V2_AES | _V2_CHACHA
    ring = _ring(
        AesGcmAead(),
        kms=_FixtureKms(case.data_key),
        policy=_policy(_V2_AES, all_suites),
        directory=StaticKeyDirectory(KeyRef(key_id=case.key_id, version=case.key_version)),
    )
    assert await ring.decrypt(blob, aad=case.aad) == case.plaintext


@pytest.mark.parametrize(
    "case",
    [c for c in V2_CASES if c.framing == "chunked" and c.name != "fzec2-aes-256-gcm-frame-cap"],
    ids=lambda c: c.name,
)
async def test_every_v2_chunked_fixture_opens_and_carries_its_fields(case: V2Case) -> None:
    blob, side = load_v2(case)
    header, offset = parse_chunked_header_v2(blob)

    assert header.suite == case.suite
    assert header.key_namespace == side["key_ns"]
    assert header.chunk_size == side["chunk_size"]
    assert header.stream_nonce.hex() == side["stream_nonce"]
    assert offset - 9 == side["header_len"]

    all_suites = _V1_AES | _V1_CHACHA | _V2_AES | _V2_CHACHA
    ring = _ring(
        AesGcmAead(),
        kms=_FixtureKms(case.data_key),
        policy=_policy(_V2_AES, all_suites),
        directory=StaticKeyDirectory(KeyRef(key_id=case.key_id, version=case.key_version)),
    )
    assert await _drain(ring.decrypt_stream(_one(blob), aad=case.aad)) == case.plaintext

    opener = await ring.open_chunked_stream(blob, aad=case.aad)
    assert opener.is_v2 and opener.chunk_size == case.chunk_size
    assert opener.frame_stride == 1 + case.chunk_size + 16
    last = None
    pos = offset
    index = 0
    while pos < len(blob):
        frame, pos = parse_frame_v2(blob, pos, header=header)
        out = opener.open_frame(index, frame)
        if frame.is_final:
            last = (index, out)
        index += 1
    assert last == (side["frame_count"] - 1, out)
    assert index == side["frame_count"]


async def test_the_frame_cap_fixture_parses_and_opens_its_first_and_last_frames() -> None:
    case = next(c for c in V2_CASES if c.name == "fzec2-aes-256-gcm-frame-cap")
    blob, side = load_v2(case)
    header, offset = parse_chunked_header_v2(blob)
    ring = _ring(
        AesGcmAead(),
        kms=_FixtureKms(case.data_key),
        policy=_policy(_V2_AES, _V2_AES),
        directory=StaticKeyDirectory(KeyRef(key_id=case.key_id, version=case.key_version)),
    )
    opener = await ring.open_chunked_stream(blob, aad=case.aad)
    stride = opener.frame_stride
    assert stride == 18
    first, _ = parse_frame_v2(blob, offset, header=header)
    last_offset = offset + (side["frame_count"] - 1) * stride
    last, last_end = parse_frame_v2(blob, last_offset, header=header)
    assert first.is_final is False and last.is_final is True
    assert last_end == len(blob)
    assert opener.open_frame(0, first) == case.plaintext[:1]
    assert opener.open_frame(side["frame_count"] - 1, last) == case.plaintext[-1:]


# ....................... #


@pytest.mark.parametrize("primitive", ["aes-256-gcm", "chacha20-poly1305"])
async def test_v2_writer_roundtrips_both_aeads_whole_and_chunked(primitive: str) -> None:
    aead = AesGcmAead() if primitive == "aes-256-gcm" else ChaCha20Poly1305Aead()
    issue = frozenset({f"fzev2/{primitive}", f"fzec2/{primitive}"})
    ring = _ring(aead, policy=_policy(issue, issue))

    for plaintext in (b"", b"x", b"a" * 200):
        blob = await ring.encrypt(plaintext, tenant=None, aad=b"ctx")
        assert parse_envelope(blob).suite == f"fzev2/{primitive}"
        assert await ring.decrypt(blob, aad=b"ctx") == plaintext

    for plaintext in (b"", b"x", bytes(range(256))):
        stream = await _drain(
            ring.encrypt_stream(_one(plaintext), tenant=None, aad=b"ctx", chunk_size=64)
        )
        assert stream[:5] == b"FZEc\x02"
        header, _ = parse_chunked_header_v2(stream)
        assert header.suite == f"fzec2/{primitive}"
        assert await _drain(ring.decrypt_stream(_one(stream), aad=b"ctx")) == plaintext


async def test_the_v2_sync_path_roundtrips() -> None:
    ring = _ring(policy=_policy(_V2_AES, _V2_AES))
    await ring.warm(None)
    blob = ring.encrypt_sync(b"sync value", tenant=None, aad=b"a")
    assert await ring.decrypt(blob, aad=b"a") == b"sync value"
    assert parse_envelope(blob).suite == "fzev2/aes-256-gcm"


async def test_envelope_cipher_reads_and_writes_v2() -> None:
    kms = MockKeyManagement()
    ref = KeyRef(key_id="cmk")
    cipher = EnvelopeCipher(
        kms=kms,
        aead=AesGcmAead(),
        policy=_policy(_V2_AES, _V2_AES),
        min_reader_generation=2,
    )
    blob = await cipher.encrypt(b"v", key_ref=ref, aad=b"a")
    assert parse_envelope(blob).suite == "fzev2/aes-256-gcm"
    assert await cipher.decrypt(blob, aad=b"a") == b"v"
    with pytest.raises(CoreException) as refused:
        await cipher.decrypt(blob, aad=b"b")
    assert _code(refused) == "core.crypto.aead_auth_failed"


async def test_v2_issue_stays_refused_below_generation_two_by_default() -> None:
    with pytest.raises(CoreException) as refused:
        _ring(policy=_policy(_V2_AES, _V2_AES), min_reader_generation=1)

    assert refused.value.kind is ExceptionKind.CONFIGURATION
    assert _code(refused) == "core.crypto.reader_generation_low"

    with pytest.raises(CoreException) as too_high:
        _ring(policy=_policy(_V2_AES, _V2_AES), min_reader_generation=3)

    assert _code(too_high) == "core.crypto.reader_generation_low"


# ....................... #


def _header_len_edit(blob: bytes, new_len: int) -> bytes:
    return blob[:7] + struct.pack(">H", new_len) + blob[9:]


def _builder_whole(
    *,
    suite_code: int = 37,
    key_ns: bytes = b"ns",
    key_id: bytes = b"k",
    key_version: bytes = b"",
    wrap: int = 0,
    wrapped: bytes = b"w" * 32,
    nonce: bytes = b"n" * 12,
    extra: bytes = b"",
    ciphertext: bytes = b"c" * 32,
) -> bytes:
    body = (
        bytes([len(key_ns)])
        + key_ns
        + struct.pack(">H", len(key_id))
        + key_id
        + bytes([len(key_version)])
        + key_version
        + bytes([wrap])
        + struct.pack(">H", len(wrapped))
        + wrapped
        + bytes([len(nonce)])
        + nonce
        + extra
    )
    return (
        b"FZEv\x02"
        + struct.pack(">H", suite_code)
        + struct.pack(">H", len(body))
        + body
        + ciphertext
    )


def _builder_chunked(
    *,
    suite_code: int = 39,
    key_ns: bytes = b"ns",
    key_id: bytes = b"k",
    key_version: bytes = b"",
    wrap: int = 0,
    wrapped: bytes = b"w" * 32,
    chunk_size: int = 4,
    stream_nonce: bytes = b"n" * 12,
    extra: bytes = b"",
    frames: bytes = b"\x01\x00\x00\x00\x00" + b"c" * 16,
) -> bytes:
    body = (
        bytes([len(key_ns)])
        + key_ns
        + struct.pack(">H", len(key_id))
        + key_id
        + bytes([len(key_version)])
        + key_version
        + bytes([wrap])
        + struct.pack(">H", len(wrapped))
        + wrapped
        + struct.pack(">I", chunk_size)
        + bytes([len(stream_nonce)])
        + stream_nonce
        + extra
    )
    return (
        b"FZEc\x02" + struct.pack(">H", suite_code) + struct.pack(">H", len(body)) + body + frames
    )


@pytest.mark.parametrize(
    ("blob", "code"),
    [
        (_builder_whole(suite_code=999), "core.crypto.unknown_suite"),
        (_builder_whole(wrap=2), "core.crypto.envelope_noncanonical"),
        (_builder_whole(key_ns=b"n" * 129), "core.crypto.envelope_noncanonical"),
        (_builder_whole(key_id=b"k" * 513), "core.crypto.envelope_noncanonical"),
        (_builder_whole(key_version=b"v" * 65), "core.crypto.envelope_noncanonical"),
        (_builder_whole(wrapped=b"w" * 1025), "core.crypto.envelope_noncanonical"),
        (_builder_whole(nonce=b"n" * 11), "core.crypto.envelope_noncanonical"),
        (_builder_whole(extra=b"\x00"), "core.crypto.envelope_noncanonical"),
        (_builder_whole(ciphertext=b"c" * ((16 << 20) + 17)), "core.crypto.envelope_noncanonical"),
    ],
)
def test_a_malformed_v2_whole_envelope_is_refused_with_its_code(blob: bytes, code: str) -> None:
    with pytest.raises(CoreException) as refused:
        parse_envelope(blob)
    assert _code(refused) == code


@pytest.mark.parametrize(
    ("blob", "code"),
    [
        (_builder_chunked(suite_code=999), "core.crypto.unknown_suite"),
        (_builder_chunked(wrap=2), "core.crypto.envelope_noncanonical"),
        (_builder_chunked(key_ns=b"n" * 129), "core.crypto.envelope_noncanonical"),
        (_builder_chunked(wrapped=b"w" * 1025), "core.crypto.envelope_noncanonical"),
        (_builder_chunked(stream_nonce=b"n" * 11), "core.crypto.envelope_noncanonical"),
        (_builder_chunked(extra=b"\x00"), "core.crypto.envelope_noncanonical"),
        (_builder_chunked(chunk_size=0), "core.crypto.chunked_bad_chunk_size"),
        (_builder_chunked(chunk_size=(64 << 20) + 1), "core.crypto.chunked_bad_chunk_size"),
    ],
)
def test_a_malformed_v2_chunked_header_is_refused_with_its_code(blob: bytes, code: str) -> None:
    with pytest.raises(CoreException) as refused:
        parse_chunked_header_v2(blob)
    assert _code(refused) == code


async def test_v2_frame_refusals_carry_their_codes() -> None:
    ring = _ring(policy=_policy(_V2_AES, _V2_AES))
    header_base = _builder_chunked(chunk_size=4)

    # flag other than 0/1
    bad_flag = (
        header_base[:9]
        + header_base[9 : 9 + struct.unpack_from(">H", header_base, 7)[0]]
        + b"\x02"
        + b"c" * 20
    )
    with pytest.raises(CoreException) as refused:
        parse_frame_v2(
            bad_flag,
            offset=parse_chunked_header_v2(bad_flag)[1],
            header=parse_chunked_header_v2(bad_flag)[0],
        )
    assert _code(refused) == "core.crypto.envelope_noncanonical"

    # final plaintext_len above chunk_size
    bad_len = (
        header_base[:9]
        + header_base[9 : 9 + struct.unpack_from(">H", header_base, 7)[0]]
        + b"\x01"
        + struct.pack(">I", 5)
        + b"c" * 21
    )
    h, off = parse_chunked_header_v2(bad_len)
    with pytest.raises(CoreException) as refused_len:
        parse_frame_v2(bad_len, offset=off, header=h)
    assert _code(refused_len) == "core.crypto.envelope_noncanonical"

    # real stream: frame after final, missing final
    stream = await _drain(ring.encrypt_stream(_one(b"abcdefgh"), tenant=None, chunk_size=4))
    h2, off2 = parse_chunked_header_v2(stream)
    final_frame = stream[off2 + 1 + 4 + 16 :]  # final frame after first non-final frame
    second_final = stream + final_frame
    with pytest.raises(CoreException) as trailing:
        await _drain(ring.decrypt_stream(_one(second_final)))
    assert _code(trailing) == "core.crypto.chunked_trailing_data"

    missing_final = stream[:-1]
    with pytest.raises(CoreException) as truncated:
        await _drain(ring.decrypt_stream(_one(missing_final)))
    assert _code(truncated) == "core.crypto.chunked_truncated"

    # frame index at the cap is refused before opening
    h_cap = attrs.evolve(h2, max_frames=1)
    frame, _ = parse_frame_v2(stream, off2, header=h2)
    with pytest.raises(CoreException) as cap:
        open_chunk_v2(
            AesGcmAead(), key=b"\x07" * 32, header=h_cap, caller_aad=b"", index=1, frame=frame
        )
    assert _code(cap) == "core.crypto.envelope_noncanonical"


@pytest.mark.parametrize(
    "case",
    [c for c in V2_CASES if c.name in ("fzev2-aes-256-gcm", "fzec2-aes-256-gcm-several-frames")],
    ids=lambda c: c.name,
)
async def test_every_truncation_of_a_v2_fixture_is_refused(case: V2Case) -> None:
    blob, side = load_v2(case)
    all_suites = _V1_AES | _V1_CHACHA | _V2_AES | _V2_CHACHA
    ring = _ring(
        AesGcmAead(),
        kms=_FixtureKms(case.data_key),
        policy=_policy(_V2_AES, all_suites),
        directory=StaticKeyDirectory(KeyRef(key_id=case.key_id, version=case.key_version)),
    )
    header_len = (
        9 + side["header_len"] if case.framing == "whole" else parse_chunked_header_v2(blob)[1]
    )

    for cut in range(len(blob)):
        piece = blob[:cut]
        with pytest.raises(CoreException) as refused:
            if case.framing == "whole":
                await ring.decrypt(piece, aad=case.aad)
            else:
                await _drain(ring.decrypt_stream(_one(piece), aad=case.aad))
        code = _code(refused)
        if case.framing == "whole":
            if cut < 4:
                assert code in ("core.crypto.envelope_bad_magic", "core.crypto.envelope_truncated")
            elif cut < header_len:
                assert code == "core.crypto.envelope_truncated"
            elif cut < len(blob):
                assert code == "core.crypto.aead_auth_failed"
        else:
            assert code == "core.crypto.chunked_truncated"


@pytest.mark.parametrize(
    "case",
    [c for c in V2_CASES if c.name in ("fzev2-aes-256-gcm", "fzec2-aes-256-gcm-several-frames")],
    ids=lambda c: c.name,
)
async def test_every_header_byte_flip_of_a_v2_fixture_is_refused(case: V2Case) -> None:
    blob, side = load_v2(case)
    all_suites = _V1_AES | _V1_CHACHA | _V2_AES | _V2_CHACHA
    ring = _ring(
        AesGcmAead(),
        kms=_FixtureKms(case.data_key),
        policy=_policy(_V2_AES, all_suites),
        directory=StaticKeyDirectory(KeyRef(key_id=case.key_id, version=case.key_version)),
    )
    header_len = (
        9 + side["header_len"] if case.framing == "whole" else parse_chunked_header_v2(blob)[1]
    )

    for pos in range(header_len):
        tampered = blob[:pos] + bytes([blob[pos] ^ 1]) + blob[pos + 1 :]
        with pytest.raises(CoreException):
            if case.framing == "whole":
                await ring.decrypt(tampered, aad=case.aad)
            else:
                await _drain(ring.decrypt_stream(_one(tampered), aad=case.aad))


@settings(max_examples=120, deadline=None)
@given(
    case_index=st.integers(min_value=0, max_value=len(V2_CASES) - 1),
    mode=st.sampled_from(["truncate", "flip", "append"]),
    pos=st.integers(min_value=0, max_value=500),
    mask=st.integers(min_value=1, max_value=255),
)
async def test_a_mutated_truncated_or_extended_v2_envelope_never_opens_to_other_plaintext(
    case_index: int, mode: str, pos: int, mask: int
) -> None:
    case = V2_CASES[case_index]
    blob, _ = load_v2(case)
    if mode == "truncate":
        mutated = blob[: pos % len(blob)]
    elif mode == "flip":
        at = pos % len(blob)
        mutated = blob[:at] + bytes([blob[at] ^ mask]) + blob[at + 1 :]
    else:
        mutated = blob + bytes([mask]) * (pos % 8 + 1)

    all_suites = _V1_AES | _V1_CHACHA | _V2_AES | _V2_CHACHA
    ring = _ring(
        AesGcmAead(),
        kms=_FixtureKms(case.data_key),
        policy=_policy(_V2_AES, all_suites),
        directory=StaticKeyDirectory(KeyRef(key_id=case.key_id, version=case.key_version)),
    )
    try:
        if case.framing == "whole":
            opened = await ring.decrypt(mutated, aad=case.aad)
        else:
            opened = await _drain(ring.decrypt_stream(_one(mutated), aad=case.aad))
    except CoreException:
        return

    assert opened == case.plaintext


# ....................... #


async def test_a_mixed_store_opens_every_suite_policy_lists_and_refuses_the_removed_one() -> None:
    kms = MockKeyManagement()
    v1_aes = await _ring(AesGcmAead(), kms=kms).encrypt(b"v1 aes", tenant=None)
    v1_chacha = await _ring(ChaCha20Poly1305Aead(), kms=kms).encrypt(b"v1 chacha", tenant=None)
    v2_aes = await _ring(
        AesGcmAead(), kms=kms, policy=_policy(_V2_AES, _V2_AES), min_reader_generation=2
    ).encrypt(b"v2 aes", tenant=None)
    v2_chacha = await _ring(
        ChaCha20Poly1305Aead(),
        kms=kms,
        policy=_policy(_V2_CHACHA, _V2_CHACHA),
        min_reader_generation=2,
    ).encrypt(b"v2 chacha", tenant=None)
    everything = _V1_AES | _V1_CHACHA | _V2_AES | _V2_CHACHA
    reader = _ring(
        AesGcmAead(), kms=kms, policy=_policy(_V1_AES, everything), min_reader_generation=2
    )

    assert [await reader.decrypt(v) for v in (v1_aes, v1_chacha, v2_aes, v2_chacha)] == [
        b"v1 aes",
        b"v1 chacha",
        b"v2 aes",
        b"v2 chacha",
    ]

    narrowed = _ring(
        AesGcmAead(),
        kms=kms,
        policy=_policy(_V1_AES, everything - {"fzev2/chacha20-poly1305"}),
        min_reader_generation=2,
    )
    assert await narrowed.decrypt(v2_aes) == b"v2 aes"
    with pytest.raises(CoreException) as refused:
        await narrowed.decrypt(v2_chacha)
    assert _code(refused) == "core.crypto.policy_denied"

    compatible = _ring(AesGcmAead(), kms=kms, policy=COMPATIBLE, min_reader_generation=2)
    assert await compatible.decrypt(v2_chacha) == b"v2 chacha"


async def test_one_open_attempt_per_value_even_after_failure_and_suite_swap() -> None:
    kms = MockKeyManagement()
    source = _ring(
        AesGcmAead(),
        kms=kms,
        policy=_policy(_V2_AES, _V2_AES),
        min_reader_generation=2,
    )
    blob = await source.encrypt(b"v2", tenant=None, aad=b"a")
    log: list[str] = []
    reader = _ring(
        _OpenLog(AesGcmAead(), log),
        kms=kms,
        policy=_policy(_V2_AES, _V2_AES | _V2_CHACHA),
        min_reader_generation=2,
    )
    assert await reader.decrypt(blob, aad=b"a") == b"v2"
    assert log == ["AES-256-GCM"]

    log.clear()
    tampered = blob[:-1] + bytes([blob[-1] ^ 1])
    with pytest.raises(CoreException) as failed:
        await reader.decrypt(tampered, aad=b"a")
    assert _code(failed) == "core.crypto.aead_auth_failed"
    assert log == ["AES-256-GCM"]

    # Swap the suite code to the other catalogued whole-value suite: still one attempt.
    swapped = blob[:5] + struct.pack(">H", 38) + blob[7:]
    with pytest.raises(CoreException):
        await reader.decrypt(swapped, aad=b"a")
    # No retry under the original AES suite after the swapped suite fails.
    assert log == ["AES-256-GCM"]


async def test_a_v2_value_moved_to_another_context_fails() -> None:
    ring = _ring(policy=_policy(_V2_AES, _V2_AES))
    blob = await ring.encrypt(b"secret", tenant=None, aad=b"field|a")
    for wrong in (b"field|b", b"", b"field|a|id=2"):
        with pytest.raises(CoreException) as refused:
            await ring.decrypt(blob, aad=wrong)
        assert _code(refused) == "core.crypto.aead_auth_failed"


async def test_generation_one_readers_refuse_v2_bytes_fail_closed() -> None:
    whole, _ = load_v2(next(c for c in V2_CASES if c.name == "fzev2-aes-256-gcm"))
    cblob, _ = load_v2(next(c for c in V2_CASES if c.name == "fzec2-aes-256-gcm-one-frame"))

    with pytest.raises(CoreException) as refused:
        unpack_envelope(whole)
    assert _code(refused) == "core.crypto.envelope_unsupported_scheme"

    with pytest.raises(CoreException) as refused_chunk:
        unpack_chunked_header(cblob)
    assert _code(refused_chunk) == "core.crypto.chunked_unsupported_scheme"

    reader = ChunkedStreamReader()
    reader.feed(cblob[:20])
    with pytest.raises(CoreException) as fed:
        reader.take_header()
    assert _code(fed) == "core.crypto.chunked_unsupported_scheme"

    # A generation-1 keyring (wired without a v2 read set) fails closed too.
    ring = _ring(AesGcmAead(), kms=_FixtureKms(b"\x07" * 32))
    with pytest.raises(CoreException) as no_policy:
        await ring.decrypt(whole, aad=b"")
    assert _code(no_policy) == "core.crypto.algorithm_mismatch"


async def test_v2_writes_keep_the_v1_default_and_writer_bytes_unchanged() -> None:
    for case in V1_CASES:
        assert await write_v1(case) == load_v1(case)[0]

    aes = _ring(AesGcmAead())
    chacha = _ring(ChaCha20Poly1305Aead())
    whole = await aes.encrypt(
        b"a value sealed whole", tenant=None, aad=b"forze.fixture|tenant=none|id=1"
    )
    assert parse_envelope(whole).suite == "fzev1/aes-256-gcm"
    assert whole[:5] == b"FZEv\x01"
    stream = await _drain(
        chacha.encrypt_stream(
            _one(b"one short frame"),
            tenant=None,
            aad=b"forze.storage|fixture|one|tenant=none",
            chunk_size=64,
        )
    )
    assert stream[:5] == b"FZEc\x01"
    assert (
        await _drain(
            chacha.decrypt_stream(_one(stream), aad=b"forze.storage|fixture|one|tenant=none")
        )
        == b"one short frame"
    )


async def test_a_seal_refuses_a_wrapped_data_key_over_the_suite_bound_before_writing() -> None:
    for aead, issue in ((AesGcmAead(), _V2_AES), (ChaCha20Poly1305Aead(), _V2_CHACHA)):
        ring = _ring(
            aead,
            kms=_FixedWrappedKms(1025),
            policy=_policy(issue, issue),
            min_reader_generation=2,
        )
        with pytest.raises(CoreException) as refused:
            await ring.encrypt(b"v", tenant=None)
        assert _code(refused) == "core.crypto.envelope_noncanonical"

        with pytest.raises(CoreException) as refused_stream:
            await _drain(ring.encrypt_stream(_one(b"v"), tenant=None, chunk_size=8))
        assert _code(refused_stream) == "core.crypto.envelope_noncanonical"

    # An in-bound wrapped key seals.
    ok = _ring(
        AesGcmAead(),
        kms=_FixedWrappedKms(1024),
        policy=_policy(_V2_AES, _V2_AES),
        min_reader_generation=2,
    )
    assert await ok.decrypt(await ok.encrypt(b"v", tenant=None)) == b"v"


async def test_the_yc_adapter_seal_path_asserts_the_wrapped_key_bound() -> None:
    pytest.importorskip("yandexcloud")
    from forze_kms.yc import YcKmsKeyManagement
    from forze_kms.yc.kernel.client import YcGeneratedDataKey

    @attrs.define(slots=True)
    class _YcFake:
        wrapped: bytes

        async def generate_data_key(
            self, key_id: str, *, algorithm: str = "AES_256"
        ) -> YcGeneratedDataKey:
            return YcGeneratedDataKey(
                plaintext=b"\x03" * 32,
                ciphertext=self.wrapped,
                version_id="1",
            )

        async def unwrap_data_key(self, *, wrapped: bytes, key_ref: KeyRef) -> bytes:
            return b"\x03" * 32

    oversized = YcKmsKeyManagement(client=_YcFake(b"y" * 1025))
    ring = _ring(
        AesGcmAead(),
        kms=oversized,
        policy=_policy(_V2_AES, _V2_AES),
        min_reader_generation=2,
    )
    with pytest.raises(CoreException) as refused:
        await ring.encrypt(b"v", tenant=None)
    assert _code(refused) == "core.crypto.envelope_noncanonical"

    in_bound = YcKmsKeyManagement(client=_YcFake(b"y" * 130))
    ok = _ring(
        AesGcmAead(),
        kms=in_bound,
        policy=_policy(_V2_AES, _V2_AES),
        min_reader_generation=2,
    )
    assert await ok.decrypt(await ok.encrypt(b"v", tenant=None)) == b"v"


async def test_a_stream_gets_a_fresh_data_key_never_reused_across_streams() -> None:
    kms = _CountingKms()
    ring = _ring(
        AesGcmAead(),
        kms=kms,
        policy=_policy(_V2_AES, _V2_AES),
        min_reader_generation=2,
    )
    first = await _drain(ring.encrypt_stream(_one(b"same plaintext"), tenant=None, chunk_size=4))
    second = await _drain(ring.encrypt_stream(_one(b"same plaintext"), tenant=None, chunk_size=4))

    assert kms.generate_calls == 2
    assert kms.wrapped[0] != kms.wrapped[1]
    h1, _ = parse_chunked_header_v2(first)
    h2, _ = parse_chunked_header_v2(second)
    assert h1.wrapped_dek != h2.wrapped_dek
    assert h1.stream_nonce != h2.stream_nonce
    assert first != second
    assert await _drain(ring.decrypt_stream(_one(first), tenant=None)) == b"same plaintext"
    assert await _drain(ring.decrypt_stream(_one(second), tenant=None)) == b"same plaintext"


# ....................... #


async def test_evidence_names_the_selected_issue_opener_not_the_wired_aead() -> None:
    policy = _policy(_V2_CHACHA, _V2_CHACHA)
    keyring = _ring(
        AesGcmAead(),
        policy=policy,
        min_reader_generation=2,
    )
    records = {r.component: r for r in keyring.crypto_evidence()}
    assert records["crypto.keyring/fzev2"].configured_suite == "fzev2/chacha20-poly1305"
    assert records["crypto.keyring/fzev2"].implementation == "ChaCha20Poly1305Aead"
    assert records["crypto.keyring/fzec2"].configured_suite == "fzec2/chacha20-poly1305"
    assert records["crypto.keyring/fzec2"].implementation == "ChaCha20Poly1305Aead"

    cipher = EnvelopeCipher(
        kms=MockKeyManagement(),
        aead=AesGcmAead(),
        policy=policy,
        min_reader_generation=2,
    )
    (own, _backend) = cipher.crypto_evidence()
    assert own.component == "crypto.envelope/fzev2"
    assert own.configured_suite == "fzev2/chacha20-poly1305"
    assert own.implementation == "ChaCha20Poly1305Aead"

    # The module's plaintext acceptance evidence names the same resolved issue suite/opener.
    module = CryptoDepsModule(
        kms=MockKeyManagement(),
        directory=StaticKeyDirectory(KeyRef(key_id="cmk")),
        aead=AesGcmAead(),
        required_crypto=policy,
        min_reader_generation=2,
    )
    acceptance = module._plaintext_in_force()  # pyright: ignore[reportPrivateUsage]
    plaintext_records = acceptance.crypto_evidence()
    assert plaintext_records
    assert all(
        record.component == "plaintext:*"
        and record.configured_suite == "fzev2/chacha20-poly1305"
        and record.implementation == "ChaCha20Poly1305Aead"
        for record in plaintext_records
    )


async def test_aead_seal_legacy_signature_fallback_and_internal_type_error() -> None:
    class _Legacy:
        algorithm = "AES-256-GCM"

        def seal(self, *, key: bytes, plaintext: bytes, aad: bytes = b"") -> tuple[bytes, bytes]:
            return AesGcmAead().seal(key=key, plaintext=plaintext, aad=aad)

        def open(self, *, key: bytes, nonce: bytes, ciphertext: bytes, aad: bytes = b"") -> bytes:
            return AesGcmAead().open(key=key, nonce=nonce, ciphertext=ciphertext, aad=aad)

    key = b"k" * 32
    nonce = b"n" * 12
    bound = bind_aead(_Legacy(), key)
    plaintext = b"legacy"
    _, ciphertext = bound.seal(plaintext=plaintext, aad=b"a", nonce=nonce)
    assert AesGcmAead().open(key=key, nonce=nonce, ciphertext=ciphertext, aad=b"a") == plaintext

    class _InternalTypeError:
        algorithm = "AES-256-GCM"

        def seal(
            self,
            *,
            key: bytes,
            plaintext: bytes,
            aad: bytes = b"",
            nonce: bytes | None = None,
        ) -> tuple[bytes, bytes]:
            raise TypeError("internal boom")

        def open(self, *, key: bytes, nonce: bytes, ciphertext: bytes, aad: bytes = b"") -> bytes:
            raise AssertionError("not called")

    with pytest.raises(TypeError, match="internal boom"):
        bind_aead(_InternalTypeError(), key).seal(plaintext=b"x", aad=b"", nonce=nonce)


def test_an_oversized_v2_payload_is_refused_before_the_payload_is_sliced() -> None:
    huge_payload = 16 << 20
    blob = _builder_whole(ciphertext=b"c" * (huge_payload + 17))
    header_len = 9 + int.from_bytes(blob[7:9], "big")

    class _Guard(bytes):
        def __getitem__(self, key: object) -> object:
            if isinstance(key, slice) and key.start == header_len and key.stop is None:
                raise AssertionError("payload was sliced before the bounds check")
            return super().__getitem__(key)  # type: ignore[index]

    guarded = _Guard(blob)
    # parse_whole_fields must compare the length first and refuse without slicing the payload.
    with pytest.raises(CoreException) as refused:
        from forze.base.crypto import parse_whole_fields

        parse_whole_fields(guarded)  # type: ignore[arg-type]
    assert _code(refused) == "core.crypto.envelope_noncanonical"
