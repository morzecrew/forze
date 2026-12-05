"""In-memory object storage adapter."""

from __future__ import annotations

import builtins
import hashlib
import mimetypes
from collections.abc import AsyncIterator, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import (
    Any,
    Literal,
    final,
)
from urllib.parse import quote

import attrs

from forze.application.contracts.storage import (
    DownloadedObject,
    ObjectHead,
    PresignedUrl,
    RangedDownload,
    StorageCommandPort,
    StorageQueryPort,
    StorageUploadSessionPort,
    StoredObject,
    StoredObjectPage,
    StreamedDownload,
    UploadedObject,
    UploadPart,
    UploadSession,
    validate_distinct_copy_keys,
)
from forze.application.integrations.storage.adapter import (
    _reject_duplicate_part_numbers,  # pyright: ignore[reportPrivateUsage]
    validate_storage_prefix,
)
from forze.application.integrations.storage.client import (
    ObjectStorageSSE,
    attachment_content_disposition,
    overwrite_precondition_failed,
    presign_expiry_seconds,
    unsatisfiable_range,
    validate_range,
)
from forze.base.crypto import DEFAULT_CHUNK_SIZE
from forze.base.exceptions import exc
from forze.base.primitives import utcnow, uuid7
from forze_mock.state import MockState
from forze_mock.tenancy import MockTenancyMixin, partition_namespace


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class MockStorageAdapter(
    MockTenancyMixin,
    StorageQueryPort,
    StorageCommandPort,
    StorageUploadSessionPort,
):
    """In-memory object storage adapter."""

    state: MockState
    bucket: str

    sse: ObjectStorageSSE | None = None
    """Server-side (at-rest) encryption requested for this route, mirroring the
    real adapters. No crypto runs here; the mock only **records** the request on
    every write path into :attr:`MockState.storage_sse` (and the presign log) so
    tests can assert "SSE was requested" without a live backend."""

    # ....................... #

    def _bucket(self) -> str:
        return partition_namespace(self.require_tenant_if_aware(), self.bucket)

    def _bucket_exists(self) -> bool:
        """Whether this route's container has been provisioned.

        A real store distinguishes an **absent** bucket from an **empty** one, and callers
        depend on it: ``list(missing_ok=False)`` raises on the first and returns nothing on
        the second, which is how the re-encryption sweep tells "the bucket vanished" from
        "there is nothing left to re-encrypt". The mock had no such concept — every
        accessor reached the container through ``setdefault``, so the container existed the
        moment anything asked about it and ``missing_ok`` was a documented no-op. Every
        mock-backed test of that contract was vacuously green.
        """

        return self._bucket() in self.state.storage_buckets

    # ....................... #

    def _require_bucket(self) -> None:
        """Raise the way a real store does when a read targets an absent container.

        Only the *listing* read needs this. On both S3 servers and on GCS a ``head`` of an
        absent key returns the same not-found whether or not the bucket exists — the
        distinction is not expressible at that verb — so the mock must not invent one.

        The *kind* mirrors the real backends, as it must: MinIO, floci and GCS all classify
        a missing bucket ``configuration``. They used to say ``infrastructure``, which the
        egress policy reads as retryable — so a saga or consumer retry loop would spin
        forever against a bucket that will never appear on its own. The oracle followed
        them then and follows them now; what changed is the adapters, not this line's
        deference to them. An oracle that had classified it better than production would
        have hidden the problem instead of exposing it.
        """

        if not self._bucket_exists():
            raise exc.configuration(f"Mock storage bucket {self._bucket()!r} does not exist.")

    # ....................... #

    def _provision(self) -> None:
        """Create the container on demand — what the write paths do, and only they."""

        self.state.storage_buckets.add(self._bucket())

    # ....................... #

    def _objects(self) -> dict[str, StoredObject]:
        """The stored objects, **without** conjuring the container into existence.

        Returning a detached empty mapping for an absent bucket is deliberate: a read of a
        missing key then answers not-found (which is what the real backends do) while a
        delete stays a no-op, and neither accidentally provisions. Writers must go through
        :meth:`_writable_objects`, which does provision.
        """

        return self.state.storage.get(self._bucket(), {})

    # ....................... #

    def _writable_objects(self) -> dict[str, StoredObject]:
        self._provision()

        return self.state.storage.setdefault(self._bucket(), {})

    # ....................... #

    def _payloads(self) -> dict[str, bytes]:
        return self.state.storage_bytes.get(self._bucket(), {})

    # ....................... #

    def _writable_payloads(self) -> dict[str, bytes]:
        self._provision()

        return self.state.storage_bytes.setdefault(self._bucket(), {})

    # ....................... #

    def _sse_record(self) -> dict[str, Any] | None:
        """The recordable SSE descriptor for this route (or ``None`` when off)."""

        if self.sse is None or not self.sse.requested:
            return None

        return {"mode": self.sse.mode, "key_id": self.sse.key_id}

    # ....................... #

    def _record_sse(self, key: str) -> None:
        """Record the route's requested SSE for *key* (test observability)."""

        bucket_sse = self.state.storage_sse.setdefault(self._bucket(), {})
        bucket_sse[key] = self._sse_record()

    # ....................... #

    async def upload(self, obj: UploadedObject) -> StoredObject:
        filename = obj.filename
        data = obj.data
        prefix = obj.prefix
        description = obj.description
        validate_storage_prefix(prefix)  # as the real adapter refuses it
        key = f"{prefix.strip('/') + '/' if prefix else ''}{uuid7()}"
        content_type = mimetypes.guess_type(filename)[0] or "application/octet-stream"
        stored = StoredObject(
            key=key,
            filename=filename,
            description=description,
            content_type=content_type,
            size=len(data),
            created_at=utcnow(),
            tags=dict(obj.tags) if obj.tags else None,
        )
        with self.state.lock:
            self._writable_objects()[key] = stored
            self._writable_payloads()[key] = bytes(data)
            self._record_sse(key)
        return stored

    # ....................... #

    async def upload_stream(
        self,
        chunks: AsyncIterator[bytes],
        *,
        filename: str,
        prefix: str | None = None,
        description: str | None = None,
        tags: Mapping[str, str] | None = None,
        content_type: str | None = None,
        chunk_size: int = DEFAULT_CHUNK_SIZE,
    ) -> StoredObject:
        """Drain the stream into the in-memory store (the mock holds no cipher).

        Memory is irrelevant in-process, so the mock simply accumulates and stores
        the plaintext; ``chunk_size`` (the crypto framing granularity) is a no-op here.
        """

        _ = chunk_size
        validate_storage_prefix(prefix)  # before the stream is drained, as the real adapter

        buffer = bytearray()
        async for piece in chunks:
            buffer.extend(piece)

        data = bytes(buffer)
        key = f"{prefix.strip('/') + '/' if prefix else ''}{uuid7()}"
        resolved_type = (
            content_type or mimetypes.guess_type(filename)[0] or "application/octet-stream"
        )

        stored = StoredObject(
            key=key,
            filename=filename,
            description=description,
            content_type=resolved_type,
            size=len(data),
            created_at=utcnow(),
            tags=dict(tags) if tags else None,
        )

        with self.state.lock:
            self._writable_objects()[key] = stored
            self._writable_payloads()[key] = data
            self._record_sse(key)

        return stored

    # ....................... #

    async def overwrite_stream(
        self,
        key: str,
        chunks: AsyncIterator[bytes],
        *,
        content_type: str | None = None,
        metadata: Mapping[str, str] | None = None,
        tags: Mapping[str, str] | None = None,
        chunk_size: int = DEFAULT_CHUNK_SIZE,
        if_match: str | None = None,
    ) -> StoredObject:
        """Replace the object at *key* from a stream (the mock holds no cipher).

        The mock stores plaintext, so an "re-encryption" round-trip is a faithful
        rewrite of the same bytes at the same key; it exists so a sweep can be exercised
        without a real backend.

        *if_match* mirrors the real backends' conditional completion: a missing
        object answers ``not_found`` (as it already does unconditionally — the
        write never recreates a concurrently deleted object), and a stored ETag
        that no longer matches the token answers the shared
        overwrite-precondition ``conflict``, so simulations can exercise the
        delete/overwrite race against this adapter exactly like against S3/GCS.
        """

        _ = (chunk_size, metadata)

        buffer = bytearray()
        async for piece in chunks:
            buffer.extend(piece)

        data = bytes(buffer)

        with self.state.lock:
            existing = self._objects().get(key)

            if existing is None:
                if if_match is not None:
                    # A *conditional* overwrite of an object that is gone — the delete/overwrite
                    # race. The caller asserted an ETag on something that no longer exists.
                    raise exc.not_found(f"Object not found: {key}")

                # Unconditional overwrite at a caller-supplied key: create-or-replace, matching
                # an S3/GCS ``PUT`` (and the port contract — an unconditional replace recreates a
                # missing target). This is what lets an import land a blob at its archived key on
                # a fresh backend, where nothing exists to "over"-write yet.
                stored = StoredObject(
                    key=key,
                    filename=key.rsplit("/", 1)[-1],
                    content_type=content_type or "application/octet-stream",
                    size=len(data),
                    created_at=utcnow(),
                    tags=dict(tags) if tags else None,
                )

            else:
                if if_match is not None:
                    current_etag = self._etag(self._payloads().get(key, b""))

                    if if_match.strip('"') != current_etag:
                        raise overwrite_precondition_failed(key)

                stored = attrs.evolve(
                    existing,
                    content_type=content_type or existing.content_type,
                    size=len(data),
                    # The object was rewritten, so head() and conditional downloads must
                    # see a fresh modification time rather than the original upload's.
                    created_at=utcnow(),
                    tags=dict(tags) if tags else existing.tags,
                )

            self._writable_objects()[key] = stored
            self._writable_payloads()[key] = data
            self._record_sse(key)

        return stored

    # ....................... #

    async def download_stream(self, key: str) -> StreamedDownload:
        """Return the stored bytes as a chunked async body (bounded-memory shape)."""

        with self.state.lock:
            if key not in self._objects() or key not in self._payloads():
                raise exc.not_found(f"Object not found: {key}")

            obj = self._objects()[key]
            payload = self._payloads()[key]

        step = 64 * 1024

        async def _body() -> AsyncIterator[bytes]:
            for start in range(0, len(payload), step):
                yield payload[start : start + step]

        return StreamedDownload(
            content_type=obj.content_type,
            filename=obj.filename,
            chunks=_body(),
            size=len(payload),
            etag=self._etag(payload),
            last_modified=obj.created_at,
        )

    # ....................... #

    async def download(self, key: str) -> DownloadedObject:
        with self.state.lock:
            if key not in self._objects() or key not in self._payloads():
                raise exc.not_found(f"Object not found: {key}")

            obj = self._objects()[key]
            payload = self._payloads()[key]

        return DownloadedObject(
            data=payload,
            content_type=obj.content_type,
            filename=obj.filename,
        )

    # ....................... #

    @staticmethod
    def _etag(payload: bytes) -> str:
        """Deterministic ETag: the MD5 hex digest of the bytes (S3-like, stable)."""

        return hashlib.md5(payload, usedforsecurity=False).hexdigest()

    # ....................... #

    async def head(
        self,
        key: str,
        *,
        include_tags: bool = False,
    ) -> ObjectHead:
        """Return an honest head view: size/content_type/etag/last_modified/tags.

        The ETag is a stable MD5 of the stored bytes (deterministic across
        calls); ``last_modified`` is the object's upload time (from the bound
        :class:`~forze.base.primitives.TimeSource`). ``include_tags`` is a no-op
        here — the mock always carries tags in-memory.
        """

        _ = include_tags  # tags are always available in the mock

        with self.state.lock:
            if key not in self._objects() or key not in self._payloads():
                raise exc.not_found(f"Object not found: {key}")

            obj = self._objects()[key]
            payload = self._payloads()[key]

        return ObjectHead(
            content_type=obj.content_type,
            size=len(payload),
            etag=self._etag(payload),
            last_modified=obj.created_at,
            metadata={"filename": obj.filename},
            tags=dict(obj.tags) if obj.tags else {},
        )

    # ....................... #

    async def download_range(
        self,
        key: str,
        *,
        start: int,
        end: int | None = None,
    ) -> RangedDownload:
        """Slice the stored bytes and synthesize the satisfied ``Content-Range``.

        Validates the range (``start >= 0``, ``end >= start``); a ``start``
        beyond the object size is unsatisfiable (the 416 equivalent). ``end`` is
        inclusive; ``end=None`` reads to EOF.
        """

        validate_range(start, end)

        with self.state.lock:
            if key not in self._objects() or key not in self._payloads():
                raise exc.not_found(f"Object not found: {key}")

            obj = self._objects()[key]
            payload = self._payloads()[key]

        total = len(payload)

        if total == 0 or start >= total:
            raise unsatisfiable_range(start, total)

        last = total - 1 if end is None else min(end, total - 1)
        chunk = payload[start : last + 1]
        end_byte = start + len(chunk) - 1 if chunk else start

        return RangedDownload(
            data=chunk,
            content_type=obj.content_type,
            content_range=f"bytes {start}-{end_byte}/{total}",
            total_size=total,
            filename=obj.filename,
        )

    # ....................... #

    async def download_if_changed(
        self,
        key: str,
        *,
        if_none_match: str | None = None,
        if_modified_since: datetime | None = None,
    ) -> DownloadedObject | None:
        """Compare against the stored ETag / last-modified; ``None`` when unchanged.

        Requires at least one condition. ``if_none_match`` compares the caller's
        ETag against this object's stable MD5; ``if_modified_since`` compares the
        upload time. Returns ``None`` (the 304 equivalent) when the active
        condition reports "not modified"; otherwise returns the body.

        Per RFC 7232 §6, ``If-None-Match`` takes precedence: when it is present
        ``If-Modified-Since`` is ignored entirely, matching what a real S3/GCS
        ``GetObject`` does with both headers set.
        """

        if if_none_match is None and if_modified_since is None:
            raise exc.validation(
                "download_if_changed requires at least one of if_none_match / if_modified_since",
            )

        with self.state.lock:
            if key not in self._objects() or key not in self._payloads():
                raise exc.not_found(f"Object not found: {key}")

            obj = self._objects()[key]
            payload = self._payloads()[key]

        etag = self._etag(payload)

        if if_none_match is not None:
            not_modified = if_none_match.strip('"') == etag
        elif if_modified_since is not None:
            # A naive time is UTC, as botocore and the GCS client send it.
            if if_modified_since.tzinfo is None:
                if_modified_since = if_modified_since.replace(tzinfo=UTC)

            not_modified = obj.created_at <= if_modified_since
        else:  # pragma: no cover - guarded above
            not_modified = False

        if not_modified:
            return None

        return DownloadedObject(
            data=payload,
            content_type=obj.content_type,
            filename=obj.filename,
        )

    # ....................... #

    async def presign_download(
        self,
        key: str,
        *,
        expires_in: timedelta,
        response_filename: str | None = None,
    ) -> PresignedUrl:
        """Issue a deterministic fake download URL and record it on the state.

        Mirrors the real backends: signing is local, existence is not
        checked, and the 7-day S3/GCS expiry cap is enforced. ``expires_at``
        derives from the ambient
        :class:`~forze.base.primitives.TimeSource`, so frozen time makes the
        URL fully deterministic. A *response_filename* is rendered as the real
        adapter renders it and carried, percent-encoded, in the URL's
        ``response-content-disposition`` parameter and the record's
        ``content_disposition``.
        """

        return self.__presign(
            key,
            expires_in=expires_in,
            method="GET",
            content_disposition=(
                attachment_content_disposition(response_filename)
                if response_filename is not None
                else None
            ),
        )

    # ....................... #

    async def presign_upload(
        self,
        key: str,
        *,
        expires_in: timedelta,
        content_type: str | None = None,
        create_only: bool = False,
    ) -> PresignedUrl:
        """Issue a deterministic fake upload URL and record it on the state.

        Mirrors the real backends: the 7-day S3/GCS expiry cap is enforced
        and a bound *content_type* is echoed in
        :attr:`PresignedUrl.headers`. ``expires_at`` derives from the ambient
        :class:`~forze.base.primitives.TimeSource`, so frozen time makes the
        URL fully deterministic. *create_only* adds the S3-shaped
        ``If-None-Match: *`` header and is recorded as ``create_only``; the mock
        performs no PUT, so nothing enforces it here.
        """

        return self.__presign(
            key,
            expires_in=expires_in,
            method="PUT",
            content_type=content_type,
            create_only=create_only,
        )

    # ....................... #

    def __presign(
        self,
        key: str,
        *,
        expires_in: timedelta,
        method: Literal["GET", "PUT"],
        content_type: str | None = None,
        content_disposition: str | None = None,
        create_only: bool = False,
    ) -> PresignedUrl:
        seconds = presign_expiry_seconds(expires_in)
        bucket = self._bucket()

        expires_at = utcnow() + timedelta(seconds=seconds)
        op = "get" if method == "GET" else "put"
        url = f"mock://{bucket}/{key}?op={op}&expires={expires_at.isoformat()}"

        if content_disposition is not None:
            url += f"&response-content-disposition={quote(content_disposition, safe='')}"

        headers: dict[str, str] = {}

        if content_type is not None:
            headers["Content-Type"] = content_type

        if create_only:
            headers["If-None-Match"] = "*"

        # Mirror the real S3 adapter: an SSE-KMS presigned PUT returns the SSE
        # request headers the uploader must send; SSE-S3 / off add none. (GCS
        # presign carries no CMEK header — its mock route leaves sse off.)
        sse_record = self._sse_record() if method == "PUT" else None

        if method == "PUT" and self.sse is not None and self.sse.mode == "kms":
            headers["x-amz-server-side-encryption"] = "aws:kms"

            if self.sse.key_id:
                headers["x-amz-server-side-encryption-aws-kms-key-id"] = self.sse.key_id

        with self.state.lock:
            record: dict[str, Any] = {
                "bucket": bucket,
                "key": key,
                "method": method,
                "expires_at": expires_at,
                "content_type": content_type,
            }

            if content_disposition is not None:
                record["content_disposition"] = content_disposition

            if create_only:
                record["create_only"] = True

            if method == "PUT":
                record["sse"] = sse_record
                self._record_sse(key)
                # A presigned PUT is a write path: the object it authorises lands in this
                # container, so the container comes into existence here as it does on the
                # real backends. Done under the lock with every other state mutation, and
                # here rather than in the caller so the "PUT means write" rule has one home
                # — presign_download is a read and deliberately provisions nothing.
                self._provision()

            self.state.storage_presigns.append(record)

        return PresignedUrl(
            url=url,
            method=method,
            expires_at=expires_at,
            headers=headers,
        )

    # ....................... #

    async def delete(self, key: str) -> None:
        with self.state.lock:
            self._objects().pop(key, None)
            self._payloads().pop(key, None)

    # ....................... #

    async def copy(self, src_key: str, dst_key: str) -> ObjectHead:
        """Copy bytes + metadata + tags under *dst_key*; return the new head.

        The destination's stored object is a fresh copy keyed by *dst_key* with
        the upload time refreshed from the bound ``TimeSource``; the ETag (a
        stable MD5 of the bytes) matches the source since the bytes are
        identical.

        A copy onto its own key is refused, as the real adapter refuses it — the mock allowed
        it, and a same-key copy is exactly the caller mistake that AWS S3 and MinIO reject.
        """

        validate_distinct_copy_keys(src_key, dst_key)

        return await self.__copy(src_key, dst_key, delete_source=False)

    # ....................... #

    async def move(self, src_key: str, dst_key: str) -> ObjectHead:
        """Copy to *dst_key* then delete *src_key* (non-atomic), return the head.

        A self-move is refused for the same reason a self-copy is: it is a caller mistake
        whose outcome would otherwise depend on the backend.
        """

        validate_distinct_copy_keys(src_key, dst_key)

        return await self.__copy(src_key, dst_key, delete_source=True)

    # ....................... #

    async def __copy(
        self,
        src_key: str,
        dst_key: str,
        *,
        delete_source: bool,
    ) -> ObjectHead:
        now = utcnow()

        with self.state.lock:
            if src_key not in self._objects() or src_key not in self._payloads():
                raise exc.not_found(f"Object not found: {src_key}")

            src = self._objects()[src_key]
            payload = bytes(self._payloads()[src_key])

            dst = StoredObject(
                key=dst_key,
                filename=src.filename,
                description=src.description,
                content_type=src.content_type,
                size=len(payload),
                created_at=now,
                tags=dict(src.tags) if src.tags else None,
            )

            self._writable_objects()[dst_key] = dst
            self._writable_payloads()[dst_key] = payload
            self._record_sse(dst_key)

            # No self-move guard needed: both callers validate distinct keys first.
            if delete_source:
                self._objects().pop(src_key, None)
                self._payloads().pop(src_key, None)
                self.state.storage_sse.get(self._bucket(), {}).pop(src_key, None)

        return ObjectHead(
            content_type=dst.content_type,
            size=len(payload),
            etag=self._etag(payload),
            last_modified=now,
            metadata={"filename": dst.filename},
            tags=dict(dst.tags) if dst.tags else {},
        )

    # ....................... #

    async def put_object_tags(
        self,
        key: str,
        tags: Mapping[str, str],
    ) -> None:
        """Replace the stored object's tags (full replacement)."""

        with self.state.lock:
            if key not in self._objects():
                raise exc.not_found(f"Object not found: {key}")

            obj = self._objects()[key]
            self._writable_objects()[key] = attrs.evolve(
                obj,
                tags=dict(tags) if tags else None,
            )

    # ....................... #

    async def list(
        self,
        limit: int,
        offset: int,
        *,
        prefix: str | None = None,
        include_tags: bool = False,
        missing_ok: bool = False,
    ) -> StoredObjectPage:
        """List stored objects with pagination.

        ``include_tags`` is accepted for port compatibility but adds nothing
        here: the mock stores tags in-memory and always includes them, so
        the guarantee is already satisfied (no extra work either way).

        ``missing_ok`` is honored, and used to be the one place where it was not. A list
        over a never-provisioned bucket raises like a real store, and passing
        ``missing_ok=True`` turns that into an empty listing flagged
        ``container_missing`` — the distinction the re-encryption sweep relies on to tell a
        *vanished* bucket from an *emptied* one. It was previously documented as a
        deliberate no-op ("the mock has no bucket concept"), which made every mock-backed
        test of the contract pass without exercising anything.
        """

        _ = include_tags  # tags are always included for free in the mock
        validate_storage_prefix(prefix)  # as the real adapter refuses it

        with self.state.lock:
            # Inside the lock with the read it guards: checking existence outside it would
            # test one snapshot of the state and then list another.
            if not self._bucket_exists():
                if not missing_ok:
                    self._require_bucket()

                return StoredObjectPage(objects=[], total=0, container_missing=True)

            rows = list(self._objects().values())
        # As the real adapter: a leading ``/`` is ignored, a trailing one kept as a folder.
        prefix = (prefix or "").lstrip("/")

        if prefix:
            rows = [row for row in rows if row.key.startswith(prefix)]
        # Lexicographic by key, as an object store lists. The mock returned insertion order,
        # which happens to agree while keys are generated (uuid7 sorts by time) and diverges
        # the moment a caller supplies its own — an archived key on an import, say.
        rows.sort(key=lambda row: row.key)

        return StoredObjectPage(objects=rows[offset : offset + limit], total=len(rows))

    # ....................... #
    # Resumable multipart upload sessions.

    def _sessions(self) -> dict[str, dict[int, bytes]]:
        return self.state.storage_multipart.setdefault(self._bucket(), {})

    def _session_keys(self) -> dict[str, str]:
        return self.state.storage_multipart_keys.setdefault(self._bucket(), {})

    # ....................... #

    async def begin_upload(
        self,
        key: str,
        *,
        content_type: str | None = None,
    ) -> UploadSession:
        """Open a multipart session: mint an upload id, register an empty session."""

        upload_id = str(uuid7())
        bucket = self._bucket()

        with self.state.lock:
            # A write path, so it creates the container on demand like the real backends.
            self._provision()
            self._sessions()[upload_id] = {}
            self._session_keys()[upload_id] = key

        return UploadSession(
            key=key,
            upload_id=upload_id,
            bucket=bucket,
            content_type=content_type,
        )

    # ....................... #

    async def presign_part(
        self,
        session: UploadSession,
        part_number: int,
        *,
        expires_in: timedelta,
    ) -> PresignedUrl:
        """Issue a deterministic ``mock://...part=N`` URL recording the intent.

        The mock has no real HTTP, so the URL is informational; tests drive the
        actual part bytes through the :meth:`deposit_part` seam (mirroring what
        a client ``PUT`` to this URL would do against a real backend).
        """

        if part_number < 1:
            raise exc.validation(
                f"Multipart part_number must be >= 1, got {part_number}",
            )

        seconds = presign_expiry_seconds(expires_in)
        bucket = session.bucket or self._bucket()
        expires_at = utcnow() + timedelta(seconds=seconds)
        url = (
            f"mock://{bucket}/{session.key}?op=upload_part"
            f"&upload_id={session.upload_id}&part={part_number}"
            f"&expires={expires_at.isoformat()}"
        )

        with self.state.lock:
            self.state.storage_presigns.append(
                {
                    "bucket": bucket,
                    "key": session.key,
                    "method": "PUT",
                    "expires_at": expires_at,
                    "content_type": session.content_type,
                    "upload_id": session.upload_id,
                    "part_number": part_number,
                }
            )

        return PresignedUrl(url=url, method="PUT", expires_at=expires_at)

    # ....................... #

    def deposit_part(
        self,
        session: UploadSession,
        part_number: int,
        data: bytes,
    ) -> UploadPart:
        """Test seam: deposit a part's bytes into the session (no real HTTP).

        Stands in for the client ``PUT`` to a presigned part URL. Parts may be
        deposited in parallel and out of order; :meth:`complete_upload`
        assembles them in ``part_number`` order. Returns the
        :class:`UploadPart` (with the mock's stable MD5 etag) the application
        would carry back from the client.
        """

        if part_number < 1:
            raise exc.validation(
                f"Multipart part_number must be >= 1, got {part_number}",
            )

        payload = bytes(data)

        with self.state.lock:
            sessions = self._sessions()

            if session.upload_id not in sessions:
                raise exc.not_found(
                    f"Unknown upload session: {session.upload_id}",
                )

            sessions[session.upload_id][part_number] = payload

        return UploadPart(
            part_number=part_number,
            etag=self._etag(payload),
            size=len(payload),
        )

    # ....................... #

    async def list_parts(self, session: UploadSession) -> builtins.list[UploadPart]:
        """Report the parts already deposited, ascending by part number."""

        with self.state.lock:
            sessions = self._sessions()

            if session.upload_id not in sessions:
                raise exc.not_found(
                    f"Unknown upload session: {session.upload_id}",
                )

            parts = dict(sessions[session.upload_id])

        return [
            UploadPart(
                part_number=n,
                etag=self._etag(parts[n]),
                size=len(parts[n]),
            )
            for n in sorted(parts)
        ]

    # ....................... #

    async def list_uploads(self, key: str) -> builtins.list[UploadSession]:
        """Report the open sessions targeting *key*."""

        bucket = self._bucket()

        with self.state.lock:
            upload_ids = [u for u, k in self._session_keys().items() if k == key]

        return [UploadSession(key=key, upload_id=u, bucket=bucket) for u in upload_ids]

    # ....................... #

    async def complete_upload(
        self,
        session: UploadSession,
        parts: Sequence[UploadPart],
        *,
        create_only: bool = False,
    ) -> ObjectHead:
        """Assemble deposited parts in part-number order into the stored object.

        The *parts* argument selects which deposited parts to assemble (in
        ascending ``part_number`` order); the resulting object's bytes are the
        concatenation. Head fields (etag/size) are computed like
        :meth:`upload`, ``last_modified`` from the bound ``TimeSource``. With
        *create_only* an existing object at the key refuses the assembly, as the
        backends' conditional completion does.
        """

        if not parts:
            raise exc.validation("complete_upload requires at least one part")

        _reject_duplicate_part_numbers(parts)

        now = utcnow()
        content_type = (
            session.content_type
            or mimetypes.guess_type(session.key)[0]
            or "application/octet-stream"
        )

        with self.state.lock:
            sessions = self._sessions()

            if session.upload_id not in sessions:
                raise exc.not_found(
                    f"Unknown upload session: {session.upload_id}",
                )

            if create_only and session.key in self._objects():
                raise overwrite_precondition_failed(session.key)

            deposited = sessions[session.upload_id]
            ordered = sorted(parts, key=lambda p: p.part_number)

            chunks: list[bytes] = []

            for part in ordered:
                if part.part_number not in deposited:
                    raise exc.not_found(
                        f"Part {part.part_number} was never uploaded for "
                        f"session {session.upload_id}",
                    )

                chunks.append(deposited[part.part_number])

            payload = b"".join(chunks)

            stored = StoredObject(
                key=session.key,
                filename=session.key.rsplit("/", 1)[-1],
                description=None,
                content_type=content_type,
                size=len(payload),
                created_at=now,
                tags=None,
            )

            self._writable_objects()[session.key] = stored
            self._writable_payloads()[session.key] = payload
            self._record_sse(session.key)
            del sessions[session.upload_id]
            self._session_keys().pop(session.upload_id, None)

        return ObjectHead(
            content_type=content_type,
            size=len(payload),
            etag=self._etag(payload),
            last_modified=now,
            metadata={"filename": stored.filename},
            tags={},
        )

    # ....................... #

    async def abort_upload(self, session: UploadSession) -> None:
        """Discard the session and its accumulated parts (best-effort idempotent)."""

        with self.state.lock:
            self._sessions().pop(session.upload_id, None)
            self._session_keys().pop(session.upload_id, None)
