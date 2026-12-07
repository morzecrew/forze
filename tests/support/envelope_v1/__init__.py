"""Golden v1 envelopes: the bytes the keyring writes, pinned byte for byte.

Each case keeps two files here, written once and never rewritten:

- ``<case>.hex``: the envelope as the keyring wrote it, in hex, 64 characters a line (the
  repository refuses binaries);
- ``<case>.json``: its sidecar, holding the data key, the AAD and the plaintext in hex, with
  the AEAD label, the key reference and, for a stream, the chunk size it was written under.

The writer is the keyring as it ships, wired with a key backend that returns one fixed data key
and a secret entropy source that yields fixed nonces, so :func:`write` reproduces a case's bytes
exactly. A change that alters them fails the tests, and that failure is the review: a stored
envelope cannot be recalled.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any, Final, Literal

import attrs

from forze.application.contracts.crypto import (
    AesGcmAead,
    ChaCha20Poly1305Aead,
    DataKey,
    KeyRef,
    StaticKeyDirectory,
)
from forze.application.integrations.crypto import Keyring
from forze.base.crypto import Aead
from forze.base.exceptions import exc
from forze.base.primitives import bind_secret_entropy

# ----------------------- #

HERE: Final = Path(__file__).parent

KEY_ID: Final = "fixture-kek"

_WRAPPED: Final = bytes(range(48))
"""What the fixture key backend returns as the wrapped data key: synthetic, but a realistic
length."""

_DATA_KEYS: Final[dict[str, bytes]] = {
    "AES-256-GCM": b"\x07" * 32,
    "ChaCha20-Poly1305": b"\x09" * 32,
}

_AEADS: Final[dict[str, type[AesGcmAead] | type[ChaCha20Poly1305Aead]]] = {
    "AES-256-GCM": AesGcmAead,
    "ChaCha20-Poly1305": ChaCha20Poly1305Aead,
}

# ....................... #


@attrs.define(slots=True, frozen=True, kw_only=True)
class Case:
    """One golden envelope: how it was written."""

    name: str
    framing: Literal["whole", "chunked"]
    alg: str
    key_version: str | None
    plaintext: bytes
    aad: bytes
    chunk_size: int | None = None

    @property
    def data_key(self) -> bytes:
        return _DATA_KEYS[self.alg]

    def aead(self) -> Aead:
        return _AEADS[self.alg]()


_PATTERN: Final = bytes(range(256))

CASES: Final[tuple[Case, ...]] = (
    Case(
        name="fzev1-aes-256-gcm",
        framing="whole",
        alg="AES-256-GCM",
        key_version="3",
        plaintext=b"a value sealed whole",
        aad=b"forze.fixture|tenant=none|id=1",
    ),
    Case(
        name="fzev1-aes-256-gcm-no-key-version",
        framing="whole",
        alg="AES-256-GCM",
        key_version=None,
        plaintext=b"a value sealed whole",
        aad=b"forze.fixture|tenant=none|id=2",
    ),
    Case(
        name="fzev1-chacha20-poly1305",
        framing="whole",
        alg="ChaCha20-Poly1305",
        key_version="3",
        plaintext=b"a value sealed whole",
        aad=b"forze.fixture|tenant=none|id=3",
    ),
    Case(
        name="fzev1-chacha20-poly1305-no-key-version",
        framing="whole",
        alg="ChaCha20-Poly1305",
        key_version=None,
        plaintext=b"a value sealed whole",
        aad=b"forze.fixture|tenant=none|id=4",
    ),
    Case(
        name="fzev1-aes-256-gcm-empty",
        framing="whole",
        alg="AES-256-GCM",
        key_version="3",
        plaintext=b"",
        aad=b"",
    ),
    Case(
        name="fzev1-aes-256-gcm-64kib",
        framing="whole",
        alg="AES-256-GCM",
        key_version="3",
        plaintext=_PATTERN * 256,
        aad=b"forze.fixture|tenant=none|id=6",
    ),
    Case(
        name="fzec1-aes-256-gcm-one-frame",
        framing="chunked",
        alg="AES-256-GCM",
        key_version="3",
        plaintext=b"one short frame",
        aad=b"forze.storage|fixture|one|tenant=none",
        chunk_size=64,
    ),
    Case(
        name="fzec1-aes-256-gcm-several-frames",
        framing="chunked",
        alg="AES-256-GCM",
        key_version="3",
        plaintext=_PATTERN[:200],
        aad=b"forze.storage|fixture|several|tenant=none",
        chunk_size=64,
    ),
    Case(
        name="fzec1-aes-256-gcm-exact-multiple",
        framing="chunked",
        alg="AES-256-GCM",
        key_version=None,
        plaintext=_PATTERN[:192],
        aad=b"forze.storage|fixture|multiple|tenant=none",
        chunk_size=64,
    ),
    Case(
        name="fzec1-aes-256-gcm-empty",
        framing="chunked",
        alg="AES-256-GCM",
        key_version="3",
        plaintext=b"",
        aad=b"forze.storage|fixture|empty|tenant=none",
        chunk_size=64,
    ),
    Case(
        name="fzec1-chacha20-poly1305-several-frames",
        framing="chunked",
        alg="ChaCha20-Poly1305",
        key_version="3",
        plaintext=_PATTERN[:200],
        aad=b"forze.storage|fixture|chacha|tenant=none",
        chunk_size=64,
    ),
)

# ....................... #


@attrs.define(slots=True)
class FixedNonces:
    """Secret entropy that yields the same bytes for the same sequence of requests."""

    _counter: int = 0

    def secret_bytes(self, n: int) -> bytes:
        self._counter += 1
        out = b""

        while len(out) < n:
            out += hashlib.sha256(b"forze.fixture|%d|%d" % (self._counter, len(out))).digest()

        return out[:n]


@attrs.define(slots=True, frozen=True)
class FixtureKms:
    """A key backend holding one data key: what the fixtures were wrapped under."""

    data_key: bytes = attrs.field(repr=False)
    wrapped: bytes = _WRAPPED

    async def generate_data_key(self, key_ref: KeyRef) -> DataKey:
        return DataKey(
            plaintext=self.data_key,
            wrapped=self.wrapped,
            key_id=key_ref.key_id,
            key_version=key_ref.version,
        )

    async def unwrap_data_key(self, *, wrapped: bytes, key_ref: KeyRef) -> bytes:
        if wrapped != self.wrapped or key_ref.key_id != KEY_ID:
            raise exc.validation("Not a fixture data key", code="tests.fixture_kms")

        return self.data_key


def keyring(case: Case, *, aead: Aead | None = None, **kw: Any) -> Keyring:
    """A keyring that unwraps *case*'s data key, wired with *case*'s AEAD unless given one."""

    return Keyring(
        kms=FixtureKms(case.data_key),
        aead=aead if aead is not None else case.aead(),
        directory=StaticKeyDirectory(KeyRef(key_id=KEY_ID, version=case.key_version)),
        **kw,
    )


async def _pieces(data: bytes) -> AsyncIterator[bytes]:
    for i in range(0, len(data), 7):
        yield data[i : i + 7]


async def write(case: Case, **kw: Any) -> bytes:
    """Write *case* as the keyring does, with the fixed data key and nonces; *kw* reaches the
    keyring, such as a policy, which must change no byte written."""

    ring = keyring(case, **kw)

    with bind_secret_entropy(FixedNonces()):
        if case.framing == "whole":
            return await ring.encrypt(case.plaintext, tenant=None, aad=case.aad)

        out = bytearray()

        async for piece in ring.encrypt_stream(
            _pieces(case.plaintext),
            tenant=None,
            aad=case.aad,
            chunk_size=case.chunk_size or 0,
        ):
            out += piece

        return bytes(out)


# ....................... #


def load(case: Case) -> tuple[bytes, dict[str, Any]]:
    """The committed envelope of *case* and its sidecar."""

    blob = bytes.fromhex("".join((HERE / f"{case.name}.hex").read_text().split()))
    sidecar = json.loads((HERE / f"{case.name}.json").read_text())

    return blob, sidecar


def sidecar(case: Case) -> dict[str, Any]:
    """The sidecar :func:`write_case` commits beside *case*'s envelope."""

    return {
        "format": "FZEv" if case.framing == "whole" else "FZEc",
        "alg": case.alg,
        "key_id": KEY_ID,
        "key_version": case.key_version,
        "chunk_size": case.chunk_size,
        "data_key": case.data_key.hex(),
        "wrapped_dek": _WRAPPED.hex(),
        "aad": case.aad.hex(),
        "plaintext": case.plaintext.hex(),
    }


async def write_case(case: Case) -> None:
    """Commit *case*'s files. Run once, when a case is added; never to refresh one."""

    hexed = (await write(case)).hex()
    lines = [hexed[i : i + 64] for i in range(0, len(hexed), 64)]
    (HERE / f"{case.name}.hex").write_text("\n".join(lines) + "\n")
    (HERE / f"{case.name}.json").write_text(json.dumps(sidecar(case), indent=2) + "\n")
