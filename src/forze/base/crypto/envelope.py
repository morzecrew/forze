"""Self-describing wire format for envelope-encrypted values.

An :class:`EncryptedEnvelope` carries everything needed to decrypt a value
*without* out-of-band metadata: which key (and key version) wrapped the data
key, which AEAD algorithm produced the ciphertext, the per-message nonce, the
wrapped data key, and the ciphertext itself. Because the envelope is
self-describing, rotating the key-encryption key forward never orphans existing
data — each stored value names the key version that decrypts it.

The packed form is a stable, length-prefixed binary layout prefixed with a magic
marker so callers can cheaply distinguish ciphertext from legacy plaintext (see
:func:`is_envelope`). The layout is pure ``struct`` — no third-party dependency.
"""

import base64
import struct
from typing import cast, final

import attrs

from ..exceptions import exc
from .envelope_v2 import PROVIDER_DEFAULT, WrapScheme, parse_whole_fields
from .suites import SuiteDescriptor, SuiteId, v1_suite

# ----------------------- #

_MAGIC = b"FZEv"
"""Magic marker identifying a packed Forze envelope (``FZE`` + format family)."""

ENVELOPE_B64_PREFIX = base64.b64encode(_MAGIC[:3]).decode("ascii")
"""Fixed leading characters of any base64-encoded envelope.

Base64 maps each independent group of three source bytes to four output
characters, and every envelope begins with :data:`_MAGIC`, so its base64 form
always starts with the encoding of the magic's first three bytes. A stored string
lacking this prefix therefore cannot be an envelope — a cheap discriminator that
lets read paths skip a base64 decode on legacy-plaintext values."""

_SCHEME_VERSION = 1
"""Current envelope scheme version (bumped on incompatible layout changes)."""

_HEADER = struct.Struct(">4sB")
"""Magic (4 bytes) + scheme version (1 byte)."""

_U8 = struct.Struct(">B")
_U16 = struct.Struct(">H")

_FIELD_LENGTH_WIDTHS = (_U8.size, _U16.size, _U8.size, _U8.size, _U16.size)
"""Length-prefix widths of the variable fields in wire order — ``alg``, ``key_id``,
``key_version``, ``nonce``, ``wrapped_dek`` — mirroring :func:`pack_envelope`."""

# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class EncryptedEnvelope:
    """Decrypt-everything-you-need metadata wrapped around a ciphertext.

    All byte fields are raw (not base64). Use :func:`pack_envelope` /
    :func:`unpack_envelope` to move between this object and its wire form.
    """

    alg: str
    """AEAD algorithm identifier that produced :attr:`ciphertext` (e.g. the
    value of :attr:`forze.base.crypto.Aead.algorithm`)."""

    key_id: str
    """Identifier of the key-encryption key (CMK) that wrapped the data key."""

    key_version: str | None
    """Version of the key-encryption key, when the backend exposes one. Carried
    so a rotated key can still resolve the version that wrapped historical data."""

    nonce: bytes
    """Per-message nonce/IV used by the AEAD seal operation."""

    wrapped_dek: bytes
    """Data-encryption key wrapped (encrypted) under the key-encryption key."""

    ciphertext: bytes
    """AEAD ciphertext (including any authentication tag the algorithm appends)."""


# ....................... #


def pack_envelope(envelope: EncryptedEnvelope) -> bytes:
    """Serialize an :class:`EncryptedEnvelope` to its self-describing wire form."""

    key_version = envelope.key_version
    fields = (
        envelope.alg.encode("utf-8"),
        envelope.key_id.encode("utf-8"),
        b"" if key_version is None else key_version.encode("utf-8"),
        envelope.nonce,
        envelope.wrapped_dek,
    )
    parts: list[bytes] = [_HEADER.pack(_MAGIC, _SCHEME_VERSION)]

    for width, payload in zip(_FIELD_LENGTH_WIDTHS, fields, strict=True):
        length = len(payload)
        max_len = (1 << (width * 8)) - 1

        if length > max_len:
            raise exc.validation(
                f"Envelope field exceeds maximum length {max_len}",
                code="core.crypto.envelope_field_too_large",
                details={"length": length, "max": max_len},
            )

        parts.append(length.to_bytes(width))  # big-endian
        parts.append(payload)

    # Ciphertext is the unbounded tail — no length prefix needed.
    parts.append(envelope.ciphertext)

    return b"".join(parts)


# ....................... #


def is_envelope(blob: bytes) -> bool:
    """Return whether *blob* begins with the Forze envelope magic marker.

    Cheap discriminator for read paths that must tolerate a mix of encrypted and
    legacy-plaintext values during a migration.
    """

    return blob[: len(_MAGIC)] == _MAGIC


# ....................... #


def _missing_length_header(offset: int, size: int) -> Exception:
    return exc.validation(
        "Truncated envelope: missing length header",
        code="core.crypto.envelope_truncated",
        details={"offset": offset, "size": size},
    )


# ....................... #


def _field_past_end(offset: int, length: int, size: int) -> Exception:
    return exc.validation(
        "Truncated envelope: declared field runs past end of buffer",
        code="core.crypto.envelope_truncated",
        details={"offset": offset, "need": length, "size": size},
    )


# ....................... #


def ensure_algorithm(envelope: EncryptedEnvelope, cipher_algorithm: str) -> None:
    """Guard that *cipher_algorithm* can open *envelope*, else raise a clear error.

    The envelope names the AEAD that produced its ciphertext. If the wired cipher
    differs (e.g. the deployment switched ``AesGcmAead`` → ``ChaCha20Poly1305Aead``
    after data was written), opening would fail as an opaque ``aead_auth_failed``
    tamper error. This surfaces the real cause instead.
    """

    if envelope.alg != cipher_algorithm:
        raise exc.validation(
            f"Envelope was sealed with {envelope.alg!r} but the wired cipher is "
            f"{cipher_algorithm!r}; the matching AEAD is required to decrypt it",
            code="core.crypto.algorithm_mismatch",
            details={"envelope_alg": envelope.alg, "cipher_alg": cipher_algorithm},
        )


# ....................... #


def _unpack_v1_fields(
    blob: bytes,
) -> tuple[str, str, str | None, bytes, bytes, bytes]:
    """Decode the length-prefixed fields of a validated v1 envelope."""

    size = len(blob)

    # One straight pass over the length-prefixed fields: lengths are read by indexing
    # (big-endian) rather than one helper call and ``struct`` unpack per field — this
    # runs once per encrypted value on every read.
    offset = _HEADER.size
    fields: list[bytes] = []

    for width in _FIELD_LENGTH_WIDTHS:
        start = offset + width

        if start > size:
            raise _missing_length_header(offset, size)

        length = blob[offset] if width == 1 else (blob[offset] << 8) | blob[offset + 1]
        offset = start + length

        if offset > size:
            raise _field_past_end(start, length, size)

        fields.append(blob[start:offset])

    alg_raw, key_id_raw, key_version_raw, nonce, wrapped_dek = fields
    ciphertext = blob[offset:]

    try:
        alg = alg_raw.decode("utf-8")
        key_id = key_id_raw.decode("utf-8")
        key_version = key_version_raw.decode("utf-8") or None
    except UnicodeDecodeError as error:
        raise exc.validation(
            "Malformed envelope: text field is not valid UTF-8",
            code="core.crypto.envelope_bad_encoding",
        ) from error

    return alg, key_id, key_version, nonce, wrapped_dek, ciphertext


def _check_v1_header(blob: bytes) -> None:
    """Validate the v1 magic, length and scheme version."""

    if not is_envelope(blob):
        raise exc.validation(
            "Not a Forze envelope (missing magic marker)",
            code="core.crypto.envelope_bad_magic",
        )

    size = len(blob)

    if size < _HEADER.size:
        raise exc.validation(
            "Truncated envelope: missing header",
            code="core.crypto.envelope_truncated",
            details={"size": size},
        )

    scheme = blob[_HEADER.size - 1]

    if scheme != _SCHEME_VERSION:
        raise exc.validation(
            f"Unsupported envelope scheme version {scheme}",
            code="core.crypto.envelope_unsupported_scheme",
            details={"scheme": scheme, "supported": _SCHEME_VERSION},
        )


def unpack_envelope(blob: bytes) -> EncryptedEnvelope:
    """Parse a packed envelope, validating its magic and scheme version.

    :raises CoreException: ``validation`` kind when *blob* is not a Forze
        envelope, uses an unsupported scheme version, or is truncated/malformed.
    """

    _check_v1_header(blob)
    alg, key_id, key_version, nonce, wrapped_dek, ciphertext = _unpack_v1_fields(blob)

    return EncryptedEnvelope(
        alg=alg,
        key_id=key_id,
        key_version=key_version,
        nonce=nonce,
        wrapped_dek=wrapped_dek,
        ciphertext=ciphertext,
    )


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class ParsedEnvelope:
    """A whole-value envelope with the suite its header names: what a reader dispatches on.

    Built by :func:`parse_envelope`. Unlike :class:`EncryptedEnvelope`, it carries no free
    algorithm label, only a catalogued suite id, so a reader opens it with that suite alone.
    """

    suite: SuiteId
    """The catalogued suite the envelope was sealed under, such as ``fzev1/aes-256-gcm``."""

    key_id: str
    """Identifier of the key-encryption key that wrapped the data key."""

    key_version: str | None
    """Version of the key-encryption key, when the backend reported one."""

    nonce: bytes
    """Per-message nonce used by the AEAD seal operation."""

    wrapped_dek: bytes
    """Data-encryption key wrapped under the key-encryption key."""

    ciphertext: bytes
    """AEAD ciphertext, tag included."""

    key_namespace: str | None = None
    """Provider namespace of the key identity; ``None`` for v1."""

    wrap: WrapScheme = PROVIDER_DEFAULT
    """How the data key was wrapped; ``PROVIDER_DEFAULT`` for v1."""

    associated_prefix: bytes = b""
    """Every v2 byte before the payload, authenticated with the caller AAD; ``b""`` for v1."""


# ....................... #


def parse_envelope(blob: bytes) -> ParsedEnvelope:
    """Parse a packed envelope and name the suite it was sealed under.

    A version 1 envelope names its AEAD by a label, which a closed table maps to one suite:
    ``AES-256-GCM`` to ``fzev1/aes-256-gcm`` and ``ChaCha20-Poly1305`` to
    ``fzev1/chacha20-poly1305``. Any other label is refused, never matched loosely.

    :param blob: The packed envelope.
    :returns: The envelope, with its suite in place of its label.
    :raises CoreException: ``validation``: what :func:`unpack_envelope` raises for bytes that
        are not a well-formed envelope, and ``core.crypto.unknown_suite`` for a label outside
        the table, without echoing it.
    """

    if not is_envelope(blob):
        raise exc.validation(
            "Not a Forze envelope (missing magic marker)",
            code="core.crypto.envelope_bad_magic",
        )

    if len(blob) < _HEADER.size:
        raise exc.validation(
            "Truncated envelope: missing header",
            code="core.crypto.envelope_truncated",
            details={"size": len(blob)},
        )

    if blob[_HEADER.size - 1] == 2:
        fields = parse_whole_fields(blob)
        descriptor = cast("SuiteDescriptor", fields["descriptor"])

        return ParsedEnvelope(
            suite=descriptor.id,
            key_namespace=fields["key_namespace"],  # type: ignore[arg-type]
            key_id=fields["key_id"],  # type: ignore[arg-type]
            key_version=fields["key_version"],  # type: ignore[arg-type]
            wrap=fields["wrap"],  # type: ignore[arg-type]
            wrapped_dek=fields["wrapped_dek"],  # type: ignore[arg-type]
            nonce=fields["nonce"],  # type: ignore[arg-type]
            associated_prefix=fields["associated_prefix"],  # type: ignore[arg-type]
            ciphertext=fields["ciphertext"],  # type: ignore[arg-type]
        )

    scheme = blob[_HEADER.size - 1]

    if scheme != _SCHEME_VERSION:
        raise exc.validation(
            f"Unsupported envelope scheme version {scheme}",
            code="core.crypto.envelope_unsupported_scheme",
            details={"scheme": scheme, "supported": _SCHEME_VERSION},
        )

    alg, key_id, key_version, nonce, wrapped_dek, ciphertext = _unpack_v1_fields(blob)

    return ParsedEnvelope(
        suite=v1_suite(alg, chunked=False).id,
        key_id=key_id,
        key_version=key_version,
        nonce=nonce,
        wrapped_dek=wrapped_dek,
        ciphertext=ciphertext,
        key_namespace=None,
        wrap=PROVIDER_DEFAULT,
        associated_prefix=b"",
    )
