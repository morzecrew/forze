from collections.abc import AsyncIterator, Mapping
from datetime import datetime
from typing import Final, Literal, final
from uuid import UUID

import attrs

from forze.base.exceptions import exc

# ----------------------- #

RANGE_WHOLE_PAYLOAD_UNSUPPORTED_CODE: Final[str] = "core.storage.range_whole_payload_unsupported"
"""Error code raised when a ranged read is attempted on a whole-payload-encrypted object (a single
AEAD blob that cannot be sliced). Shared so the raising adapter and any transport handling the
fallback (e.g. the FastAPI streaming route) reference one symbol and cannot drift apart."""

# ....................... #

SELF_COPY_CODE: Final[str] = "core.storage.self_copy"
"""Error code (``validation`` kind) for a copy whose destination key equals its source.

Enforced by the adapter rather than left to the backend because object stores disagree: AWS S3
and MinIO reject a no-op same-key ``CopyObject`` while other implementations accept it, so
without this guard the outcome of a caller's mistake would depend on which server is wired."""


def validate_distinct_copy_keys(src_key: str, dst_key: str) -> None:
    """Refuse a copy or move whose destination equals its source.

    Shared by both verbs and both adapters. ``move`` is a copy followed by a delete, so it
    inherits the same backend disagreement — and it read worse than ``copy`` did: the copy
    half raised on AWS/MinIO and silently did nothing elsewhere, while the delete half was
    skipped, leaving a call that "succeeded" without moving anything on some servers and
    failed on others.

    :raises CoreException: ``validation`` with code :data:`SELF_COPY_CODE`.
    """

    if src_key == dst_key:
        raise exc.validation(
            f"Cannot copy an object onto itself ({src_key!r}); a copy needs a "
            "destination key that differs from its source.",
            code=SELF_COPY_CODE,
        )


# ....................... #


def tenant_key_prefix(tenant_id: UUID) -> str:
    """The first key segment of every object a tenant-aware storage route holds for a tenant.

    Keys the adapter mints carry it, and a key a caller mints itself (a presigned upload's)
    must too: a tenant-aware adapter refuses any other key with
    ``core.storage.key_outside_tenant``. Shared so the two cannot drift apart.

    :param tenant_id: The tenant the key belongs to.
    :returns: The prefix segment, without a trailing ``/``.
    """

    return f"tenant_{tenant_id}"


# ....................... #

RANGE_NOT_SATISFIABLE_CODE: Final[str] = "range_not_satisfiable"
"""Error code (``precondition`` kind) raised when a ranged read starts past the end of the
object — the HTTP 416 equivalent. The *plaintext* end: on a client-side-encrypting route only
the adapter knows where that is (the stored size is the ciphertext length), so a transport
translating this to 416 must react to the error rather than pre-computing the boundary from a
``head``. Shared so the raising adapters/clients and those transports reference one symbol."""

# ....................... #

OVERWRITE_PRECONDITION_FAILED_CODE: Final[str] = "core.storage.overwrite_precondition_failed"
"""Error code (``conflict`` kind) raised when a conditional
:meth:`~forze.application.contracts.storage.StorageCommandPort.overwrite_stream` finds the
object's ETag no longer matching its ``if_match`` token — the object was replaced by
concurrent traffic between the caller's ``head`` and the write becoming visible. Shared so
the raising adapters and callers reacting to the mismatch (e.g. a re-encryption sweep
re-reading and retrying) reference one symbol and cannot drift apart. A conditional
overwrite of an object that was *deleted* concurrently surfaces as ``not_found`` instead
(the backends answer 404, not 412, for a vanished target)."""

# ....................... #

READ_PRECONDITION_FAILED_CODE: Final[str] = "core.storage.read_precondition_failed"
"""Error code (``conflict`` kind) raised when a
:meth:`~forze.application.contracts.storage.StorageQueryPort.download_stream` (or a ranged read
of a client-side-encrypted object, which takes several GETs) finds the object replaced between
two of its reads. The read fails rather than splice two versions; a caller that wants the new
version reads again. An object *deleted* mid-read surfaces as ``not_found`` instead."""

# ....................... #

CREDENTIALS_UNAVAILABLE_CODE: Final[str] = "core.storage.credentials_unavailable"
"""Error code (``unavailable`` kind, 503, retryable) raised when a storage whose credentials
arrive at runtime has none it can use. Either the app's credentials provider has none (it
answered that nothing is there, for instance before an operator has entered them, or handed
over credentials that had already expired), or the credentials an operation holds have run
out before it could presign a URL, which consults no provider. The code alone cannot tell
these apart, so it is no proof that setup is missing: a frontend deciding whether to show a
setup screen asks the app whether credentials were ever entered. A storage never falls back
to an ambient identity instead."""

# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class _InternalMetadata:
    """Optional metadata for an object."""

    filename: str
    """Original filename associated with the object."""

    created_at: datetime
    """Backend timestamp when the object was created."""

    size: int
    """Object size in bytes."""


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class UploadedObject:
    """Value object for an uploaded object."""

    filename: str
    """Original filename associated with the upload."""

    data: bytes
    """Raw bytes payload to store."""

    description: str | None = None
    """Optional human-readable description."""

    tags: Mapping[str, str] | None = None
    """Optional tags associated with the object."""

    prefix: str | None = None
    """Optional key prefix (folder-like namespace)."""


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class DownloadedObject:
    """Value object for a downloaded object."""

    data: bytes
    """Raw object payload."""

    content_type: str
    """MIME content type of the downloaded data."""

    filename: str
    """Original filename associated with the downloaded data."""


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class ObjectMetadata(_InternalMetadata):
    """Value object for an object metadata."""

    description: str | None = None
    """Optional human-readable description."""


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class StoredObject(_InternalMetadata):
    """Value object for a stored object."""

    key: str
    """Opaque storage key used to retrieve the object later."""

    content_type: str
    """MIME content type of the stored data."""

    tags: Mapping[str, str] | None = None
    """Optional tags associated with the object."""

    description: str | None = None
    """Optional human-readable description."""


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class StoredObjectPage:
    """One page of a listing, plus whether the container was there to list.

    The third field exists because ``missing_ok=True`` otherwise *erases* the answer to a
    question its callers still need. An absent container and an empty one both reduce to
    zero objects, and under per-tenant buckets — where a tenant's container is created by
    its first write — the absent case is the normal state of every tenant that has not
    uploaded yet. A listing route could not tell an unprovisioned tenant from an idle one,
    and neither could an operator reading its output.
    """

    objects: list[StoredObject]
    """Objects on this page, lexicographically by key."""

    total: int
    """Total matching objects across all pages; ``0`` when the container is missing."""

    container_missing: bool = False
    """``True`` only when ``missing_ok`` turned an absent container into this empty page.

    Never ``True`` for a container that exists and holds nothing — that is the distinction.
    Always ``False`` when ``missing_ok`` is not set, because the listing raises instead.
    """


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class ObjectHead:
    """Honest head/metadata view of a stored object.

    Distinct from :class:`ObjectMetadata` / :class:`StoredObject`, whose
    ``filename`` / ``created_at`` fields are *envelope*-shaped (they describe
    the metadata convention :meth:`StorageCommandPort.upload` writes). An
    object stored through a presigned direct ``PUT`` carries **no** such
    envelope, yet still has a head — content type, byte size, ETag, last-mod
    time, and whatever user metadata/tags the uploader (or backend) set. This
    value object mirrors exactly what a backend ``HEAD`` request honestly
    returns, so it works for both enveloped and raw objects.
    """

    content_type: str = "application/octet-stream"
    """MIME content type of the object."""

    size: int = 0
    """Content length in bytes."""

    etag: str = ""
    """Entity tag (surrounding quotes stripped when applicable); empty when the
    backend does not surface one."""

    last_modified: datetime | None = None
    """Backend last-modification timestamp, or ``None`` when unavailable."""

    metadata: Mapping[str, str] = attrs.field(factory=dict[str, str])
    """User-defined metadata key-value pairs as the backend stores them
    (the raw envelope keys for enveloped objects; whatever the uploader set
    for raw presigned uploads)."""

    tags: Mapping[str, str] = attrs.field(factory=dict[str, str])
    """Object tags. Population follows the ``include_tags`` guarantee of
    :meth:`StorageQueryPort.head`: with ``False`` (default) this may be empty on
    backends that need an extra call to fetch tags (S3); with ``True`` it is
    guaranteed populated. Backends that round-trip tags for free (GCS, mock)
    include them either way."""


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class RangedDownload:
    """A partial-content download satisfying a byte-range request."""

    data: bytes
    """The bytes of the satisfied range (``end`` inclusive per HTTP)."""

    content_type: str
    """MIME content type of the object."""

    content_range: str
    """The satisfied range as an HTTP ``Content-Range`` value, e.g.
    ``bytes 0-499/1234`` (``start-end/total``)."""

    total_size: int
    """Full object size in bytes (the ``total`` in :attr:`content_range`)."""

    filename: str = ""
    """Best-known filename (decoded metadata-envelope filename when present, else the key's
    basename) — resolved the same way as :attr:`StreamedDownload.filename` so a ``Range`` and a full
    download advertise the same ``Content-Disposition``. Empty when the adapter does not resolve one."""


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class StreamedDownload:
    """A bounded-memory download whose body is consumed one chunk at a time.

    The :attr:`chunks` async iterator yields decoded plaintext in transport-sized
    pieces, so a large (optionally client-side-encrypted) object never has to be
    held whole in memory. Iterate it exactly once.
    """

    content_type: str
    """MIME content type of the object."""

    filename: str
    """Best-known filename (metadata-envelope filename when present, else the key's
    basename — streamed/raw objects carry no envelope)."""

    chunks: AsyncIterator[bytes] = attrs.field(eq=False, repr=False)
    """The plaintext body as an async stream of byte pieces (single-use)."""

    size: int | None = None
    """Full plaintext size when known up front (``None`` for a client-side-encrypted
    object, whose plaintext length is not recorded in the raw stored size)."""

    etag: str = ""
    """Backend entity tag of the stored object (empty when the backend surfaces none). Carried
    here so a caller that already opened the stream — a plain, unconditional download — has the
    cache validator without a second ``head`` round-trip."""

    last_modified: datetime | None = None
    """Backend last-modification timestamp, or ``None`` when unavailable — the time-based cache
    validator, alongside :attr:`etag`."""


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class PresignedUrl:
    """A time-limited URL granting direct (unauthenticated) object access.

    **Trust model.** Anyone holding :attr:`url` can perform :attr:`method` on
    the object until :attr:`expires_at` — the URL *is* the credential. Treat
    it like a secret: hand it only to the intended client, prefer short
    expiries, and never log it (:attr:`url` is excluded from ``repr`` so the
    value object itself is safe to log/trace).

    The backend signature may also bind request headers (e.g. a constrained
    ``Content-Type`` on uploads); :attr:`headers` carries everything the
    client **must** send verbatim for the request to verify.
    """

    url: str = attrs.field(repr=False)
    """The presigned URL. The bearer credential itself — excluded from
    ``repr`` so accidental logging of the value object does not leak it."""

    method: Literal["GET", "PUT"]
    """HTTP method the signature authorizes."""

    expires_at: datetime
    """UTC instant after which the URL stops verifying."""

    headers: Mapping[str, str] = attrs.field(factory=dict[str, str])
    """Headers the client **must** send with the request (the signature binds
    them); empty when the request needs no extra headers."""


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class UploadSession:
    """A resumable multipart-upload session against a single object key.

    Returned by :meth:`StorageUploadSessionPort.begin_upload` and threaded back
    into every later call (presign / list / complete / abort). It is the
    **handle** the application persists (or hands to the client) to resume or
    finish an upload that may span many independently-uploaded parts.

    **Backend divergence (internal).** The :attr:`upload_id` carries whatever
    the backend needs to address the in-progress upload — an S3 ``UploadId`` on
    native multipart, or a temp part-key namespace token on GCS compose-based
    multipart. The application must treat it as opaque.

    **Credential.** :attr:`upload_id` is excluded from ``repr``: an S3
    ``UploadId`` grants the ability to add/complete parts on the key, and the
    GCS namespace token names where part bytes land — neither should leak into
    logs or traces.
    """

    key: str
    """Final object key the assembled upload lands at (validated against
    traversal, exactly like :meth:`StorageCommandPort.upload`'s keys)."""

    upload_id: str = attrs.field(repr=False)
    """Opaque, backend-specific upload credential (S3 ``UploadId`` / GCS temp
    namespace token). Excluded from ``repr`` — treat it as a secret. The
    application **must** persist it (or hand it to the client) to resume,
    complete, or abort the session later; only
    :meth:`StorageUploadSessionPort.list_uploads` recovers it, for an abort."""

    bucket: str | None = None
    """Resolved physical bucket the upload targets, when the adapter chooses to
    surface it; ``None`` leaves bucket resolution implicit (the adapter
    re-resolves the tenant bucket on each call)."""

    content_type: str | None = None
    """MIME type bound at :meth:`StorageUploadSessionPort.begin_upload` time, or
    ``None`` when not specified."""


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class UploadPart:
    """One part of a multipart upload.

    Parts are 1-indexed and may be uploaded **in parallel and out of order**.
    On completion the backend assembles them in ascending :attr:`part_number`
    order regardless of upload order.

    **Backend divergence (internal).** On S3 native multipart each uploaded
    part returns an :attr:`etag` (in the ``PUT`` response header) that
    ``CompleteMultipartUpload`` requires — so the application must carry the
    ETag back from the client. On GCS compose-based multipart parts are
    addressed by name/order, not ETag, so :attr:`etag` is unused there and may
    be empty. :attr:`size` is informational (populated by
    :meth:`StorageUploadSessionPort.list_parts` on resume; ignored on the way
    in).
    """

    part_number: int = attrs.field(validator=attrs.validators.ge(1))
    """1-indexed position of this part (``>= 1``). Parts assemble in ascending
    order on completion."""

    etag: str = ""
    """Entity tag the backend returned for this uploaded part (S3: required by
    ``CompleteMultipartUpload``, carried back from the client's part ``PUT``
    response; GCS: unused, may be empty)."""

    size: int = 0
    """Part size in bytes when known (surfaced by :meth:`list_parts` on resume);
    ``0`` when unknown or not yet uploaded."""
