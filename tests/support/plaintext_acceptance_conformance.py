"""Plaintext acceptance: the matrix every encrypting decoder answers alike.

Each decoder is wrapped as an :class:`AcceptanceSource`: it can store a value of each kind in
:data:`KINDS` and read one back through a :class:`PlaintextGate`. :func:`assert_acceptance`
drives one source through every mode in :data:`MODES` and every kind, and asserts:

- valid ciphertext opens to its cleartext in every mode;
- plaintext, and plaintext shaped like the source's ciphertext, passes exactly when the mode
  tolerates it (``tolerate``, or an allowance in force), and is refused otherwise: with
  ``core.crypto.plaintext_rejected`` on a store of record, with a miss on a cache-like source;
- tampered or malformed recognized ciphertext, and ciphertext whose key backend is unavailable
  or times out, never returns a value in any mode;
- each tolerated or refused value is counted once under the source's plane, and a value that
  opens is not counted.

Kept here rather than beside one decoder because the value is the comparison: a matrix that
lives with the payload helper drifts the moment storage needs one.

Used by ``tests/unit/test_forze/application/integrations/crypto/test_plaintext_acceptance.py``.
"""

from __future__ import annotations

import base64
from collections.abc import Awaitable, Callable, Mapping
from datetime import timedelta
from typing import Any, Final

import attrs

from forze.application.contracts.crypto import (
    PLAINTEXT_REJECTED_CODE,
    AesGcmAead,
    DataKey,
    KeyRef,
    LegacyPlaintext,
    PlaintextAcceptance,
    PlaintextGate,
    StaticKeyDirectory,
    plaintext_reads,
)
from forze.application.contracts.crypto.plaintext import plane_of
from forze.application.integrations.crypto import Keyring
from forze.base.exceptions import CoreException, exc
from forze.base.primitives import utcnow
from forze_mock import MockKeyManagement

# ----------------------- #

MISS: Final = object()
"""What a cache-like source's read returns for an entry it treats as a miss."""

KINDS: Final = (
    "plaintext",
    "wrapper_shaped",
    "valid",
    "tampered",
    "malformed",
    "kms_unavailable",
    "kms_timeout",
)
"""Every stored value the matrix reads."""

MODES: Final = ("tolerate", "reject", "allowed", "lapsed")
"""``allowed`` and ``lapsed`` are ``reject`` with an allowance for the source, in force or not."""

_TOLERATED: Final = frozenset({"tolerate", "allowed"})
_PLAINTEXT: Final = frozenset({"plaintext", "wrapper_shaped"})

# ....................... #


@attrs.define(slots=True)
class _FailingKms:
    """A key backend that wraps keys but cannot unwrap them: unavailable, or timing out."""

    inner: MockKeyManagement
    error: Callable[[], CoreException]

    async def generate_data_key(self, key_ref: KeyRef) -> DataKey:
        return await self.inner.generate_data_key(key_ref)

    async def unwrap_data_key(self, *, wrapped: bytes, key_ref: KeyRef) -> bytes:
        raise self.error()


def keyring(kms: Any | None = None) -> Keyring:
    """A fresh keyring, so every read meets a cold data-key cache and asks the backend."""

    return Keyring(
        kms=kms if kms is not None else MockKeyManagement(),
        aead=AesGcmAead(),
        directory=StaticKeyDirectory(KeyRef(key_id="cmk")),
    )


def failing_keyring(kind: str) -> Keyring:
    """A keyring whose backend raises ``unavailable`` or ``timeout`` on every unwrap."""

    if kind == "kms_unavailable":
        error: Callable[[], CoreException] = lambda: exc.unavailable("Key backend is down.")
    else:
        error = lambda: exc.timeout("Key backend timed out.")

    return keyring(_FailingKms(inner=MockKeyManagement(), error=error))


def flip_last_byte(blob: bytes) -> bytes:
    """*blob* with its authentication tag's last byte changed."""

    return blob[:-1] + bytes([blob[-1] ^ 0x01])


def flip_last_byte_b64(text: str) -> str:
    """The base64 *text* of a blob with its last byte changed."""

    return base64.b64encode(flip_last_byte(base64.b64decode(text))).decode("ascii")


MALFORMED_ENVELOPE: Final = b"FZEv\x00\x00\x00"
"""Bytes that carry the envelope magic and nothing an envelope needs after it."""

# ....................... #


@attrs.define(slots=True, frozen=True, kw_only=True)
class AcceptanceSource:
    """One decoder, as the matrix drives it."""

    name: str
    """``<plane>:<name>``: the source the gate is resolved for."""

    store: Callable[[str, Keyring], Awaitable[Any]]
    """Build the stored value of a kind in :data:`KINDS`, sealing with the keyring given."""

    read: Callable[[Any, Keyring, PlaintextGate], Awaitable[Any]]
    """Read a stored value through the gate and the keyring given: the decoded value, compared
    with :attr:`expected`, or :data:`MISS`."""

    expected: Mapping[str, Any]
    """What ``plaintext``, ``wrapper_shaped`` and ``valid`` read back as when they pass."""

    cache_like: bool = False
    """Whether a refused value is a miss rather than an error."""


def acceptance(mode: str, source: str) -> PlaintextAcceptance:
    """The declaration of *mode*, as in force now."""

    now = utcnow()
    allowance = {
        "allowed": now + timedelta(days=1),
        "lapsed": now - timedelta(days=1),
    }

    declared = PlaintextAcceptance(
        default="tolerate" if mode == "tolerate" else "reject",
        allow=tuple(
            LegacyPlaintext(source=source, until=until, owner="data team", reason="backfill")
            for key, until in allowance.items()
            if key == mode
        ),
    )

    return declared.in_force(now)


async def _outcome(source: AcceptanceSource, kind: str, mode: str) -> tuple[str, Any]:
    sealing = keyring()
    stored = await source.store(kind, sealing)
    reading = failing_keyring(kind) if kind.startswith("kms_") else keyring()
    gate = acceptance(mode, source.name).gate(source.name)

    try:
        value = await source.read(stored, reading, gate)

    except CoreException as error:
        return "raised", error

    return ("miss", None) if value is MISS else ("value", value)


async def assert_acceptance(source: AcceptanceSource) -> None:
    """Drive *source* through every mode and kind and assert the matrix."""

    plane = plane_of(source.name)

    for mode in MODES:
        for kind in KINDS:
            tolerated_before, refused_before = (c.get(plane, 0) for c in plaintext_reads())
            outcome, value = await _outcome(source, kind, mode)
            tolerated_after, refused_after = (c.get(plane, 0) for c in plaintext_reads())
            counted = (tolerated_after - tolerated_before, refused_after - refused_before)
            where = f"{source.name} {mode} {kind}: {outcome} {value!r}"

            if kind == "valid":
                assert (outcome, value) == ("value", source.expected[kind]), where
                assert counted == (0, 0), where

            elif kind in _PLAINTEXT and mode in _TOLERATED:
                assert (outcome, value) == ("value", source.expected[kind]), where
                assert counted == (1, 0), where

            elif kind in _PLAINTEXT:
                if source.cache_like:
                    assert outcome == "miss", where
                else:
                    assert outcome == "raised", where
                    assert value.code == PLAINTEXT_REJECTED_CODE, where

                assert counted == (0, 1), where

            else:
                # Recognized ciphertext: opened or refused, never handed back as stored.
                assert outcome == "raised", where
                assert value.code != PLAINTEXT_REJECTED_CODE, where
                assert counted == (0, 0), where


__all__ = [
    "KINDS",
    "MALFORMED_ENVELOPE",
    "MISS",
    "MODES",
    "AcceptanceSource",
    "acceptance",
    "assert_acceptance",
    "failing_keyring",
    "flip_last_byte",
    "flip_last_byte_b64",
    "keyring",
]
