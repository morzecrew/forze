"""The archive's manifest and the scope that produced it — the plain, first, human surface.

``manifest.json`` is never compressed and always written last: it names every other file, its
checksum and row count, the registry fingerprint the whole archive is valid against, and what an
importer must rebuild rather than expect to find. An importer reads it before touching a single
row, so a corrupt payload, an incompatible target, or a missing file is a loud refusal up front,
never a scatter of silently absent documents.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import json
import re
from collections.abc import Sequence
from datetime import datetime
from typing import Any, Literal
from uuid import UUID

import orjson
from pydantic import BaseModel, ConfigDict, Field

from forze.application.contracts.crypto.signing import Signature

from .format import Compression

# ----------------------- #

FORMAT_VERSION = "2"
"""The archive layout version. An importer refuses a format it does not know.

Version 2: a full-system archive carries one section per declared tenant
(``tenants/<uuid>/…``, recorded in ``scope.tenants``), and a per-tenant archive's sealed frames
bind the tenant into their AAD — version-1 archives (whose full scope silently covered a single
partition) are refused rather than half-imported."""

FORMAT_VERSION_SIGNED = "3"
"""The signed archive layout (RFC 0113). Opt-in: written only when an exporter is given signers."""

MANIFEST_SIGNING_DOMAIN = "forze.portability.manifest/v3"
"""The signing domain of the exact ``manifest.json`` bytes."""

SIGNATURE_FILE_FORMAT = "forze.portability.signatures/v1"
"""The format tag of the detached ``manifest.sig`` document."""

SHA384_DIGEST_RE = re.compile(r"sha384:[0-9a-f]{96}")
"""The only security digest format format 3 reads today (RFC 0113 §5.4)."""

Consistency = Literal["tenant", "quiesced", "fuzzy"]
"""What the artifact claims about the moment it captured:

- ``tenant`` — a per-tenant export; consistency is the operator's claim that the tenant was quiet.
- ``quiesced`` — a full-system export taken under an *attested* quiesce (nothing moving, admission
  held). The strong claim.
- ``fuzzy`` — a full-system export whose quiesce did not attest; importable, but the manifest says
  it is not point-consistent. Opt-in to even produce.
"""


# ....................... #


class ArchiveFile(BaseModel):
    """One data file, as the manifest records it — enough to find and verify it without opening
    it. ``rows`` is the line count for a JSONL data file."""

    path: str
    sha256: str
    rows: int

    content_digest: str | None = None
    """Order-independent multiset digest of the file's canonical rows, when the writer computed
    one (JSONL data files); ``None`` otherwise. The *logical* identity — equal across re-exports
    of the same rows whatever the row order, compression or platform — where :attr:`sha256` is
    the *byte* identity only a pinned environment reproduces. Reproducibility signal, not an
    integrity check: verification stays on :attr:`sha256`."""


# ....................... #


class ScopeManifest(BaseModel):
    """The scope, flattened to JSON: what the artifact covers, and — for a tenant export — whom.

    **This record is plaintext and unauthenticated** — import treats it as a claim to be
    confirmed, never as an authority. A per-tenant import requires the caller to name the target
    tenant explicitly (and, for a sealed archive, the frames' AADs bind the tenant
    cryptographically); a full-system archive's tenant sections are bound into the file paths the
    sealed frames authenticate.
    """

    kind: Literal["tenant", "full"]
    tenant_id: UUID | None = None

    tenants: list[UUID] | None = None
    """A full-system archive's declared tenant sections (``tenants/<uuid>/…``), in walk order;
    ``None`` for a per-tenant archive, or a full one the operator declared untenanted."""


# ....................... #


class ArchiveEncryption(BaseModel):
    """Envelope-encryption record — present only for a sealed archive (RFC §9).

    Every data file and blob object is an ``FZEc`` chunked-AEAD stream sealed under one per-archive
    data key; that key is itself wrapped under a key-encryption key (a KMS/CMK) whose plaintext never
    left the KMS. An importer resolves :attr:`key_id` through its own KMS, unwraps the data key once,
    and decrypts. This record is plaintext — it is what *bootstraps* decryption — but it reveals only
    which key sealed the archive, never a byte of its contents."""

    algorithm: str
    """The AEAD that sealed each chunk (e.g. ``"AES-256-GCM"``)."""

    key_id: str
    """The key-encryption key the data key is wrapped under — resolved by the importer's KMS."""

    key_version: str | None = None
    wrapped_dek: str
    """The KEK-wrapped data key, base64-encoded (bytes do not live in JSON)."""

    chunk_size: int
    """The plaintext chunk size the writer used. Import bounds every frame by it."""


# ....................... #


class Manifest(BaseModel):
    """The archive's table of contents, integrity record, and compatibility gate."""

    format_version: str = FORMAT_VERSION
    forze_version: str
    """The framework version that wrote the archive — diagnostic, not a compatibility gate."""

    registry_fingerprint: str
    """The exporting application's `FrozenSpecRegistry.fingerprint()`. Import refuses a target
    whose own fingerprint differs: same shapes in, or nothing."""

    compression: Compression = "gzip"
    scope: ScopeManifest
    consistency: Consistency

    encryption: ArchiveEncryption | None = None
    """Envelope-encryption metadata when the archive is sealed at rest; ``None`` for a plaintext
    archive. Import fails closed if this is set and no sealer is provided — an encrypted archive is
    unreadable without its KEK, and reading it must not silently fall through to raw bytes."""

    identity_included: bool = True
    """Whether the archive carries identity/credential specs (sessions, API keys, invite/reset
    tokens, roles, grants). A **full-system** export always includes them (``True``); a
    **per-tenant** export excludes them by default (``False``) unless ``include_identity=True`` was
    passed. Read it before treating an archive as safe: ``True`` means it is a credential store (RFC
    §9). Defaults ``True`` so an archive whose producer never considered the question is treated as
    the more dangerous case."""

    files: list[ArchiveFile] = Field(default_factory=list)
    """Every data file, checksummed. Import verifies all of them before decoding any row."""

    rebuild: list[str] = Field(default_factory=list)
    """Derived planes (search indexes, projected analytics) the target must recompute — they were
    never exported. A promise the import report echoes, not a warning it buries."""

    quiesce_attestation: dict[str, Any] | None = None
    """A full-system export embeds its :class:`QuiesceReport` here as a JSON snapshot; absent for a
    per-tenant export. Kept JSON-native (not the attrs report itself) so the manifest stays a pure
    document — the report is dumped in when full-system scope lands (RFC §10 P2)."""


# ----------------------- #
# Format 3 — signed manifests (RFC 0113)


class _StrictModel(BaseModel):
    """A format-3 document: unknown fields are refused at every level (RFC 0113 §5.2)."""

    model_config = ConfigDict(extra="forbid")


class SignedScopeManifest(_StrictModel):
    """The scope claim inside a signed manifest — authenticated by the manifest signature."""

    kind: Literal["tenant", "full"]
    tenant_id: UUID | None = None
    tenants: list[UUID] | None = None


class SignedArchiveFile(_StrictModel):
    """A data file as format 3 records it: format-2 fields plus size and the security digest."""

    path: str
    sha256: str
    rows: int
    content_digest: str | None = None
    size: int = Field(ge=0)
    digest: str


class SignedArchiveEncryption(_StrictModel):
    """The encryption record in format 3: the RFC 0100 suite id replaces ``algorithm``."""

    suite: str
    key_id: str
    key_version: str | None = None
    wrapped_dek: str
    chunk_size: int


class SignaturePolicyClaim(_StrictModel):
    """The keyset trust domain and epoch the exporter signed under. Checked, never trusted."""

    trust_domain: str
    epoch: int = Field(ge=0)


class SupportFile(_StrictModel):
    """A file carried outside ``files``: a spec shape or a route's plaintext object list."""

    path: str
    size: int = Field(ge=0)
    digest: str


class SignedManifest(_StrictModel):
    """The format-3 manifest: every format-2 field plus the signed-archive commitments."""

    format_version: Literal["3"] = "3"
    forze_version: str
    registry_fingerprint: str
    compression: Compression = "gzip"
    scope: SignedScopeManifest
    consistency: Consistency
    encryption: SignedArchiveEncryption | None = None
    identity_included: bool = True
    files: list[SignedArchiveFile] = Field(default_factory=list)
    rebuild: list[str] = Field(default_factory=list)
    quiesce_attestation: dict[str, Any] | None = None
    export_id: UUID
    created_at: datetime
    signature_policy: SignaturePolicyClaim
    support_files: list[SupportFile] = Field(default_factory=list)


class _SignatureEntry(_StrictModel):
    suite: str
    provider: str
    key_id: str
    key_version: str
    value: str


class _SignatureFile(_StrictModel):
    format: Literal["forze.portability.signatures/v1"]
    signatures: list[_SignatureEntry]


def _no_duplicate_members(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}

    for name, value in pairs:
        if name in result:
            raise ValueError(f"duplicate JSON member {name!r}")

        result[name] = value

    return result


def _reject_constant(value: str) -> Any:
    raise ValueError("non-finite JSON constant")


def strict_json_loads(raw: bytes) -> Any:
    """Parse JSON bytes refusing duplicate members, non-finite constants and non-UTF-8 input."""

    try:
        text = raw.decode("utf-8")
        return json.loads(
            text,
            object_pairs_hook=_no_duplicate_members,
            parse_constant=_reject_constant,
        )

    except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as error:
        raise ValueError(str(error)) from error


def encode_signature_value(value: bytes) -> str:
    """Unpadded base64url, as RFC 0107 §5.2 writes signature bytes in JSON."""

    return base64.urlsafe_b64encode(value).rstrip(b"=").decode("ascii")


def extract_signature_value(value: str) -> bytes:
    """Decode an unpadded base64url signature, refusing malformed or non-canonical encodings."""

    if not isinstance(value, str) or re.fullmatch(r"[A-Za-z0-9_-]*", value) is None:
        raise ValueError("signature value is not base64url")

    padded = value + "=" * ((-len(value)) % 4)

    try:
        raw = base64.urlsafe_b64decode(padded.encode("ascii"))

    except (binascii.Error, ValueError) as error:
        raise ValueError("signature value is not valid base64url") from error

    if encode_signature_value(raw) != value:
        raise ValueError("signature value is not canonical base64url")

    return raw


def serialize_signature_file(signatures: Sequence[Signature]) -> bytes:
    """Serialize the detached ``manifest.sig`` document for *signatures*."""

    payload = {
        "format": SIGNATURE_FILE_FORMAT,
        "signatures": [
            {
                "suite": signature.suite,
                "provider": signature.provider,
                "key_id": signature.key_id,
                "key_version": signature.key_version,
                "value": encode_signature_value(signature.value),
            }
            for signature in signatures
        ],
    }

    return orjson.dumps(payload)


def parse_signature_file(raw: bytes, *, max_signatures: int) -> tuple[Signature, ...]:
    """Strictly parse ``manifest.sig`` into signatures, before verifying them."""

    try:
        document = _SignatureFile.model_validate(strict_json_loads(raw))

    except Exception as error:
        raise ValueError("signature file failed strict parse") from error

    if not document.signatures:
        raise ValueError("signature file holds no signatures")

    if len(document.signatures) > max_signatures:
        raise ValueError("signature file lists too many signatures")

    signatures: list[Signature] = []

    for entry in document.signatures:
        signatures.append(
            Signature(
                suite=entry.suite,
                provider=entry.provider,
                key_id=entry.key_id,
                key_version=entry.key_version,
                value=extract_signature_value(entry.value),
            )
        )

    return tuple(signatures)


def sha384_digest(raw: bytes) -> str:
    """The format-3 digest string of *raw*."""

    return "sha384:" + hashlib.sha384(raw).hexdigest()


def is_sha384_digest(value: str) -> bool:
    """Whether *value* is a ``sha384:<96 lowercase hex>`` digest string."""

    return bool(SHA384_DIGEST_RE.fullmatch(value))
