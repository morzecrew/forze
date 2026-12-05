"""The directory store's object-storage client: the shared port, over files under one root."""

import asyncio
import os
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, NoReturn, final

import attrs

from forze.application.contracts.storage import PresignedUrl
from forze.application.integrations.storage.client import (
    ObjectBody,
    ObjectStorageClientPort,
    ObjectStorageHead,
    ObjectStorageListedObject,
    ObjectStoragePartInfo,
    ObjectStorageSSE,
    normalize_list_window,
    read_precondition_failed,
    reject_contradictory_write_conditions,
    unsatisfiable_range,
    validate_range,
)
from forze.base.exceptions import CoreException, ExceptionKind, exc
from forze.base.logging import Logger

from . import disk

# ----------------------- #

logger = Logger("forze_localfs")
"""Directory store logger."""

# ....................... #


def _head(record: disk.Record) -> ObjectStorageHead:
    return ObjectStorageHead(
        content_type=record["content_type"],
        metadata=record["metadata"],
        size=record["size"],
        last_modified=datetime.fromisoformat(record["last_modified"]),
        etag=record["etag"].strip('"'),
        tags=record["tags"],
    )


def _refuse_urls() -> NoReturn:
    raise exc.configuration(
        "A directory store serves no URLs: presigned downloads, uploads and upload parts need "
        "something answering HTTP. Move the bytes through the storage ports instead.",
        code="localfs_presign_unsupported",
    )


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class LocalFsClient(ObjectStorageClientPort):
    """Object storage in a directory: each bucket is a directory under :attr:`root`.

    POSIX only, on a local filesystem: writes serialize on ``flock``, which NFS does not honor
    reliably. Every file operation runs off the event loop.
    """

    root: Path = attrs.field(converter=Path)
    """An absolute path to an existing, writable directory, checked by :meth:`startup`."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        disk.require_posix()

        if not self.root.is_absolute():
            raise exc.configuration(
                f"Directory store root {str(self.root)!r} must be an absolute path.",
                code="localfs_root_invalid",
            )

    # ....................... #

    async def _run[T](self, call: Callable[..., T], *args: Any, **kwargs: Any) -> T:
        try:
            return await asyncio.to_thread(call, *args, **kwargs)

        except OSError as error:
            raise exc.infrastructure(
                "A directory store file operation failed.", code="localfs_io_failed"
            ) from error

    def _bucket(self, bucket: str) -> Path:
        return disk.bucket_dir(self.root, bucket)

    # ....................... #

    async def startup(self) -> None:
        """Check the root, then reap the files crashed writers left. Nothing leaves the machine.

        :raises CoreException: ``configuration`` (``localfs_root_invalid``) for a root that is
            not an existing, writable directory.
        """

        if not await self._run(self._writable):
            raise exc.configuration(
                f"Directory store root {self.root} is not an existing, writable directory.",
                code="localfs_root_invalid",
            )

        if reaped := await self._run(disk.sweep, self.root):
            logger.info("Directory store swept orphan files", root=str(self.root), reaped=reaped)

    def _writable(self) -> bool:
        return self.root.is_dir() and os.access(self.root, os.W_OK | os.X_OK)

    async def close(self) -> None:
        """Nothing to close: no file stays open between calls."""

    @asynccontextmanager
    async def client(self) -> AsyncIterator["LocalFsClient"]:
        yield self

    async def health(self) -> tuple[str, bool]:
        if await self._run(self._writable):
            return "ok", True

        return f"{self.root} is not a writable directory", False

    # ....................... #

    async def bucket_exists(self, bucket: str) -> bool:
        return await self._run(disk.is_bucket, self._bucket(bucket))

    async def create_bucket(self, bucket: str) -> None:
        await self._run(disk.make_bucket, self._bucket(bucket))

    async def ensure_bucket(self, bucket: str) -> None:
        await self.create_bucket(bucket)

    async def object_exists(self, bucket: str, key: str) -> bool:
        try:
            await self.head_object(bucket, key)

        except CoreException as error:
            if error.kind is ExceptionKind.NOT_FOUND:
                return False

            raise

        return True

    # ....................... #

    async def upload_bytes(
        self,
        bucket: str,
        key: str,
        data: bytes,
        *,
        content_type: str | None = None,
        metadata: dict[str, str] | None = None,
        tags: dict[str, str] | None = None,
        sse: ObjectStorageSSE | None = None,
    ) -> None:
        """Write *data* at *key*. *sse* is ignored: the store has no server-side encryption."""

        await self._run(
            disk.put,
            self._bucket(bucket),
            key,
            [data],
            content_type=content_type or "application/octet-stream",
            metadata=metadata or {},
            tags=tags or {},
        )

    # ....................... #

    async def download_bytes(self, bucket: str, key: str) -> ObjectBody:
        def read() -> ObjectBody:
            record, blob = disk.open_object(self._bucket(bucket), key)

            with blob:
                return ObjectBody(
                    data=blob.read(),
                    content_type=record["content_type"],
                    metadata=record["metadata"],
                )

        return await self._run(read)

    async def download_range_bytes(
        self,
        bucket: str,
        key: str,
        *,
        start: int,
        end: int | None = None,
        if_match: str | None = None,
    ) -> tuple[ObjectBody, str, int]:
        """An inclusive byte range of one version; *if_match* pins it to that version's ETag."""

        validate_range(start, end)

        def read() -> tuple[ObjectBody, str, int]:
            record, blob = disk.open_object(self._bucket(bucket), key)

            with blob:
                if if_match is not None and record["etag"].strip('"') != if_match.strip('"'):
                    raise read_precondition_failed(key)

                total: int = record["size"]

                if start >= total:
                    raise unsatisfiable_range(start, total)

                last = total - 1 if end is None else min(end, total - 1)
                blob.seek(start)
                data = blob.read(last - start + 1)

            body = ObjectBody(data=data, content_type=record["content_type"])

            return body, f"bytes {start}-{last}/{total}", total

        return await self._run(read)

    async def download_bytes_conditional(
        self,
        bucket: str,
        key: str,
        *,
        if_none_match: str | None = None,
        if_modified_since: datetime | None = None,
    ) -> ObjectBody | None:
        """``None`` when the ETag matches *if_none_match*, or, without one, when the object was
        last modified at or before *if_modified_since*. A naive *if_modified_since* is UTC, as
        botocore and the GCS client send it."""

        since = (
            if_modified_since.replace(tzinfo=UTC)
            if if_modified_since is not None and if_modified_since.tzinfo is None
            else if_modified_since
        )

        def read() -> ObjectBody | None:
            record, blob = disk.open_object(self._bucket(bucket), key)

            with blob:
                if if_none_match is not None:
                    unchanged = record["etag"].strip('"') == if_none_match.strip('"')

                else:
                    modified = datetime.fromisoformat(record["last_modified"])
                    unchanged = since is not None and modified <= since

                if unchanged:
                    return None

                return ObjectBody(
                    data=blob.read(),
                    content_type=record["content_type"],
                    metadata=record["metadata"],
                )

        return await self._run(read)

    # ....................... #

    async def copy_object(
        self,
        bucket: str,
        src_key: str,
        dst_key: str,
        *,
        sse: ObjectStorageSSE | None = None,
    ) -> None:
        """A real file copy, never a link: the two objects stay independent."""

        await self._run(disk.copy, self._bucket(bucket), src_key, dst_key)

    async def put_object_tags(self, bucket: str, key: str, tags: Mapping[str, str]) -> None:
        await self._run(disk.set_tags, self._bucket(bucket), key, tags)

    async def delete_object(self, bucket: str, key: str) -> None:
        await self._run(disk.delete, self._bucket(bucket), key)

    async def list_objects(
        self,
        bucket: str,
        prefix: str | None = None,
        *,
        limit: int | None = None,
        offset: int | None = None,
        include_tags: bool = False,
    ) -> tuple[list[ObjectStorageListedObject], int]:
        """Keys under the plain string *prefix*, by key; tags come with them either way."""

        window, skip = normalize_list_window(limit, offset)
        records = await self._run(disk.list_records, self._bucket(bucket), prefix or "")
        page = [
            ObjectStorageListedObject(key=record["key"], tags=record["tags"])
            for record in records[skip : skip + window]
        ]

        return page, len(records)

    async def head_object(
        self,
        bucket: str,
        key: str,
        *,
        include_tags: bool = False,
    ) -> ObjectStorageHead:
        return _head(await self._run(disk.head, self._bucket(bucket), key))

    # ....................... #

    async def presign_download_url(
        self,
        bucket: str,
        key: str,
        *,
        expires_in: timedelta,
        content_disposition: str | None = None,
    ) -> PresignedUrl:
        _refuse_urls()

    async def presign_upload_url(
        self,
        bucket: str,
        key: str,
        *,
        expires_in: timedelta,
        content_type: str | None = None,
        sse: ObjectStorageSSE | None = None,
        create_only: bool = False,
    ) -> PresignedUrl:
        _refuse_urls()

    async def presign_multipart_part(
        self,
        bucket: str,
        key: str,
        *,
        upload_id: str,
        part_number: int,
        expires_in: timedelta,
    ) -> PresignedUrl:
        _refuse_urls()

    # ....................... #

    async def create_multipart_upload(
        self,
        bucket: str,
        key: str,
        *,
        content_type: str | None = None,
        metadata: Mapping[str, str] | None = None,
        sse: ObjectStorageSSE | None = None,
    ) -> str:
        """Open an upload. Content type and metadata bind at completion, as on GCS."""

        return await self._run(disk.create_upload, self._bucket(bucket), key)

    async def upload_multipart_part(
        self,
        bucket: str,
        key: str,
        *,
        upload_id: str,
        part_number: int,
        data: bytes,
        sse: ObjectStorageSSE | None = None,
    ) -> ObjectStoragePartInfo:
        etag = await self._run(
            disk.put_part, self._bucket(bucket), key, upload_id, part_number, data
        )

        return ObjectStoragePartInfo(part_number=part_number, etag=etag, size=len(data))

    async def list_multipart_parts(
        self,
        bucket: str,
        key: str,
        *,
        upload_id: str,
    ) -> list[ObjectStoragePartInfo]:
        parts = await self._run(disk.list_parts, self._bucket(bucket), key, upload_id)

        return [ObjectStoragePartInfo(part_number=number, size=size) for number, size in parts]

    async def list_multipart_uploads(self, bucket: str, key: str) -> list[str]:
        return await self._run(disk.list_uploads, self._bucket(bucket), key)

    async def complete_multipart_upload(
        self,
        bucket: str,
        key: str,
        *,
        upload_id: str,
        parts: Sequence[ObjectStoragePartInfo],
        content_type: str | None = None,
        metadata: Mapping[str, str] | None = None,
        sse: ObjectStorageSSE | None = None,
        if_match: str | None = None,
        create_only: bool = False,
    ) -> None:
        """Concatenate *parts*, by part number, into the object at *key*."""

        reject_contradictory_write_conditions(if_match, create_only)

        if not parts:
            raise exc.validation("complete_multipart_upload requires at least one part")

        await self._run(
            disk.complete_upload,
            self._bucket(bucket),
            key,
            upload_id,
            sorted(part.part_number for part in parts),
            content_type=content_type or "application/octet-stream",
            metadata=metadata or {},
            if_match=if_match,
            create_only=create_only,
        )

    async def abort_multipart_upload(self, bucket: str, key: str, *, upload_id: str) -> None:
        await self._run(disk.abort_upload, self._bucket(bucket), key, upload_id)
