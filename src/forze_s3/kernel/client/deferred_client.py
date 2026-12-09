"""S3 client with a fixed endpoint whose credentials come from the app at runtime."""

from __future__ import annotations

from forze_s3._compat import require_s3

require_s3()

# ....................... #

from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager, suppress
from contextvars import ContextVar
from datetime import datetime, timedelta
from functools import partial
from typing import TYPE_CHECKING, Final, final

import attrs
from botocore.exceptions import ClientError
from pydantic import SecretStr

from forze.application.contracts.storage import CREDENTIALS_UNAVAILABLE_CODE, PresignedUrl
from forze.application.contracts.transport import transport_guard_of
from forze.application.integrations.storage.client import (
    ObjectBody,
    ObjectStorageHead,
    ObjectStorageListedObject,
    ObjectStoragePartInfo,
    ObjectStorageSSE,
    presign_expiry_seconds,
)
from forze.base.exceptions import CoreException, exc
from forze.base.primitives import LeaderFollowerLane, build_routing_fingerprint, utcnow
from forze.base.serialization.pydantic import pydantic_secret_converter

from .._logger import logger
from .client import S3Client
from .port import S3ClientPort
from .value_objects import S3Config

if TYPE_CHECKING:
    # Type-only stub package; kept off the runtime import path.
    from types_aiobotocore_s3.client import S3Client as AsyncS3Client

    from forze.application.execution.context import ExecutionContext

# ----------------------- #

REJECTION_CODES: Final[frozenset[str]] = frozenset(
    {"ExpiredToken", "InvalidAccessKeyId", "InvalidToken", "SignatureDoesNotMatch", "403"}
)
"""Store error codes that mark a :class:`DeferredS3Client`'s credentials stale.

``"403"`` is a refused ``HEAD``: its response has no body, so botocore reports the bare
status. Every write starts with a ``HEAD`` of the bucket, and without it a write would keep
signing with credentials the store no longer takes. A ``HEAD`` refused for a reason other
than the credentials costs one provider call; an equal set builds no new client."""

_RESOLVE: Final = "resolve"
_CLOSED: Final = "DeferredS3Client is closed."

# ....................... #


@final
@attrs.define(frozen=True, slots=True, kw_only=True)
class S3ClientCredentials:
    """One set of S3 credentials, as a :class:`DeferredS3Client`'s provider returns it.

    *session_token* goes with a temporary key pair. *expires_at* is timezone-aware, or
    ``None`` for credentials that do not expire; the client resolves again once it is less
    than its ``refresh_margin`` away.
    """

    access_key_id: str = attrs.field(repr=False)
    secret_access_key: SecretStr = attrs.field(repr=False, converter=pydantic_secret_converter)
    session_token: SecretStr | None = attrs.field(
        default=None,
        repr=False,
        converter=attrs.converters.optional(pydantic_secret_converter),
    )
    expires_at: datetime | None = None

    # ....................... #

    def __attrs_post_init__(self) -> None:
        if not self.access_key_id or not self.secret_access_key.get_secret_value():
            raise exc.configuration(
                "S3 credentials need a non-empty access_key_id and secret_access_key."
            )

        if self.expires_at is not None and self.expires_at.utcoffset() is None:
            raise exc.configuration("S3 credentials expires_at must be timezone-aware.")


# ....................... #

type CredentialsProvider = Callable[[ExecutionContext], Awaitable[S3ClientCredentials | None]]
"""Returns the credentials for a :class:`DeferredS3Client`, or ``None`` when there are none
yet. Runs with no principal and no tenant bound, and its result serves every caller."""

# ....................... #


@attrs.define(slots=True, eq=False)
class _Inner:
    """One inner client, built from one set of credentials, and the scopes using it."""

    client: S3Client
    fingerprint: str
    expires_at: datetime | None
    resolved_at: datetime
    stale: bool = False
    users: int = 0
    retired: bool = False


@attrs.define(slots=True, eq=False)
class _Hold:
    """A scope's lease, visible to the calls nested in it while the scope is open."""

    inner: _Inner
    open: bool = True


# ....................... #


def _fingerprint(creds: S3ClientCredentials) -> str:
    return build_routing_fingerprint(
        public=[creds.access_key_id],
        secret=[creds.secret_access_key, creds.session_token],
    )


def _unavailable() -> CoreException:
    return exc.unavailable(
        "Storage credentials are not available.", code=CREDENTIALS_UNAVAILABLE_CODE
    )


def _expired(inner: _Inner) -> bool:
    return inner.expires_at is not None and inner.expires_at <= utcnow()


def _rejection_code(error: BaseException) -> str | None:
    cause: BaseException | None = error

    while cause is not None:
        if isinstance(cause, ClientError):
            code = str((cause.response.get("Error") or {}).get("Code") or "")
            return code if code in REJECTION_CODES else None

        cause = cause.__cause__

    return None


# ....................... #


class _ForwardingS3Client(S3ClientPort):
    """Port methods run on the inner client a scope leases."""

    def _scope(self) -> AbstractAsyncContextManager[S3Client]:
        raise NotImplementedError

    def _url_lifetime(self, expires_in: timedelta) -> timedelta:
        raise NotImplementedError

    # ....................... #

    @asynccontextmanager
    async def client(self) -> AsyncGenerator[AsyncS3Client]:
        """Lease the live inner client for the scope; nested calls reuse the lease."""

        async with self._scope() as inner, inner.client() as c:
            yield c

    # ....................... #

    async def bucket_exists(self, bucket: str) -> bool:
        async with self._scope() as inner:
            return await inner.bucket_exists(bucket)

    async def create_bucket(self, bucket: str) -> None:
        async with self._scope() as inner:
            await inner.create_bucket(bucket)

    async def ensure_bucket(self, bucket: str) -> None:
        async with self._scope() as inner:
            await inner.ensure_bucket(bucket)

    async def object_exists(self, bucket: str, key: str) -> bool:
        async with self._scope() as inner:
            return await inner.object_exists(bucket, key)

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
        async with self._scope() as inner:
            await inner.upload_bytes(
                bucket,
                key,
                data,
                content_type=content_type,
                metadata=metadata,
                tags=tags,
                sse=sse,
            )

    async def download_bytes(self, bucket: str, key: str) -> ObjectBody:
        async with self._scope() as inner:
            return await inner.download_bytes(bucket, key)

    async def download_range_bytes(
        self,
        bucket: str,
        key: str,
        *,
        start: int,
        end: int | None = None,
        if_match: str | None = None,
    ) -> tuple[ObjectBody, str, int]:
        async with self._scope() as inner:
            return await inner.download_range_bytes(
                bucket, key, start=start, end=end, if_match=if_match
            )

    async def download_bytes_conditional(
        self,
        bucket: str,
        key: str,
        *,
        if_none_match: str | None = None,
        if_modified_since: datetime | None = None,
    ) -> ObjectBody | None:
        async with self._scope() as inner:
            return await inner.download_bytes_conditional(
                bucket,
                key,
                if_none_match=if_none_match,
                if_modified_since=if_modified_since,
            )

    async def copy_object(
        self,
        bucket: str,
        src_key: str,
        dst_key: str,
        *,
        sse: ObjectStorageSSE | None = None,
    ) -> None:
        async with self._scope() as inner:
            await inner.copy_object(bucket, src_key, dst_key, sse=sse)

    async def put_object_tags(self, bucket: str, key: str, tags: Mapping[str, str]) -> None:
        async with self._scope() as inner:
            await inner.put_object_tags(bucket, key, tags)

    async def delete_object(self, bucket: str, key: str) -> None:
        async with self._scope() as inner:
            await inner.delete_object(bucket, key)

    async def list_objects(
        self,
        bucket: str,
        prefix: str | None = None,
        *,
        limit: int | None = None,
        offset: int | None = None,
        include_tags: bool = False,
    ) -> tuple[list[ObjectStorageListedObject], int]:
        async with self._scope() as inner:
            return await inner.list_objects(
                bucket, prefix, limit=limit, offset=offset, include_tags=include_tags
            )

    async def head_object(
        self,
        bucket: str,
        key: str,
        *,
        include_tags: bool = False,
    ) -> ObjectStorageHead:
        async with self._scope() as inner:
            return await inner.head_object(bucket, key, include_tags=include_tags)

    async def presign_download_url(
        self,
        bucket: str,
        key: str,
        *,
        expires_in: timedelta,
        content_disposition: str | None = None,
    ) -> PresignedUrl:
        async with self._scope() as inner:
            return await inner.presign_download_url(
                bucket,
                key,
                expires_in=self._url_lifetime(expires_in),
                content_disposition=content_disposition,
            )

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
        async with self._scope() as inner:
            return await inner.presign_upload_url(
                bucket,
                key,
                expires_in=self._url_lifetime(expires_in),
                content_type=content_type,
                sse=sse,
                create_only=create_only,
            )

    async def create_multipart_upload(
        self,
        bucket: str,
        key: str,
        *,
        content_type: str | None = None,
        metadata: Mapping[str, str] | None = None,
        sse: ObjectStorageSSE | None = None,
    ) -> str:
        async with self._scope() as inner:
            return await inner.create_multipart_upload(
                bucket, key, content_type=content_type, metadata=metadata, sse=sse
            )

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
        async with self._scope() as inner:
            return await inner.upload_multipart_part(
                bucket, key, upload_id=upload_id, part_number=part_number, data=data, sse=sse
            )

    async def presign_multipart_part(
        self,
        bucket: str,
        key: str,
        *,
        upload_id: str,
        part_number: int,
        expires_in: timedelta,
    ) -> PresignedUrl:
        async with self._scope() as inner:
            return await inner.presign_multipart_part(
                bucket,
                key,
                upload_id=upload_id,
                part_number=part_number,
                expires_in=self._url_lifetime(expires_in),
            )

    async def list_multipart_parts(
        self,
        bucket: str,
        key: str,
        *,
        upload_id: str,
    ) -> list[ObjectStoragePartInfo]:
        async with self._scope() as inner:
            return await inner.list_multipart_parts(bucket, key, upload_id=upload_id)

    async def list_multipart_uploads(self, bucket: str, key: str) -> list[str]:
        async with self._scope() as inner:
            return await inner.list_multipart_uploads(bucket, key)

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
        async with self._scope() as inner:
            await inner.complete_multipart_upload(
                bucket,
                key,
                upload_id=upload_id,
                parts=parts,
                content_type=content_type,
                metadata=metadata,
                sse=sse,
                if_match=if_match,
                create_only=create_only,
            )

    async def abort_multipart_upload(self, bucket: str, key: str, *, upload_id: str) -> None:
        async with self._scope() as inner:
            await inner.abort_multipart_upload(bucket, key, upload_id=upload_id)


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, eq=False)
class DeferredS3Client(_ForwardingS3Client):
    """S3 client with a fixed endpoint whose credentials come from the app at runtime.

    Nothing touches the network or the provider at startup. The first call through
    :meth:`bound` asks *credentials* for a set, once for all concurrent callers, with no
    principal and no tenant bound; ``None`` refuses the call with ``unavailable``
    (:data:`~forze.application.contracts.storage.CREDENTIALS_UNAVAILABLE_CODE`), and an
    exception the provider raises reaches the caller unchanged, caching nothing. An explicit
    pair is always passed, so botocore's default chain is never used.

    The credentials are resolved again after :meth:`invalidate`, once *expires_at* is less
    than *refresh_margin* away, after the store rejects them (:data:`REJECTION_CODES`; the
    failing call is not retried), and every *refresh_after* when set. No set is used at or
    past its *expires_at*, whatever the margin, and one the provider hands over already
    expired refuses the call as ``None`` does. A set equal to the current one keeps its
    client; a new set builds a new inner :class:`S3Client`, and the old one closes once the
    scopes using it exit. When no set can be resolved any more, the client built from the
    stale one closes the same way.

    Name it as a storage's own client (``S3StorageConfig(client=...)``); the storage hands
    its adapter :meth:`bound`. Wire :meth:`startup` and :meth:`close` with
    ``routed_client_lifecycle_step``. Its own port methods run only inside a scope a bound
    view opened, since resolving needs the call's execution context.
    """

    endpoint: str
    """S3-compatible endpoint URL, fixed for the client's life."""

    credentials: CredentialsProvider = attrs.field(repr=False)
    """Async provider of the current credentials, or ``None`` when there are none yet."""

    config: S3Config | None = attrs.field(default=None, repr=False)
    """Optional botocore configuration for every inner client."""

    refresh_margin: timedelta = timedelta(minutes=5)
    """Resolve again once ``expires_at`` is less than this far away."""

    refresh_after: timedelta | None = None
    """Resolve again once the current set is this old; ``None`` (default) never."""

    _live: _Inner | None = attrs.field(default=None, init=False, repr=False)
    _draining: set[_Inner] = attrs.field(factory=set, init=False, repr=False)
    _epoch: int = attrs.field(default=0, init=False, repr=False)
    _rejections: int = attrs.field(default=0, init=False, repr=False)
    _closed: bool = attrs.field(default=False, init=False, repr=False)
    _lane: LeaderFollowerLane[_Inner] = attrs.field(
        factory=LeaderFollowerLane, init=False, repr=False
    )
    _held: ContextVar[_Hold | None] = attrs.field(
        factory=lambda: ContextVar("deferred_s3_client", default=None),
        init=False,
        repr=False,
    )

    # ....................... #

    def __attrs_post_init__(self) -> None:
        if not self.endpoint.strip():
            raise exc.configuration("DeferredS3Client needs an endpoint.")

        if self.refresh_margin < timedelta(0):
            raise exc.configuration("DeferredS3Client refresh_margin must not be negative.")

        if self.refresh_after is not None and self.refresh_after <= timedelta(0):
            raise exc.configuration("DeferredS3Client refresh_after must be positive.")

    # ....................... #

    def bound(self, ctx: ExecutionContext) -> S3ClientPort:
        """A view of this client that resolves credentials with *ctx*: what a storage's
        adapter gets."""

        return _BoundDeferredS3Client(owner=self, ctx=ctx)

    # ....................... #

    def invalidate(self) -> None:
        """Mark the current credentials stale; the next call resolves them again.

        Synchronous, so it can be a ``LockableKeyManagement.on_lock`` callback. A call already
        running keeps the set it started with until its scope exits.
        """

        self._epoch += 1

        if self._live is not None:
            self._live.stale = True

    # ....................... #

    async def startup(self) -> None:
        """Nothing: no inner client is built and the provider is not called."""

    # ....................... #

    async def close(self) -> None:
        """Close the live inner client and every one still draining.

        Later calls refuse with ``internal``, as a closed :class:`S3Client` does, and a
        resolution still running closes the client it builds instead of keeping it. A close
        that fails or is cancelled does not stop the others; the first failure is raised once
        every client has been closed.
        """

        self._closed = True
        inners = [*self._draining, *([self._live] if self._live is not None else [])]
        self._live = None
        self._draining.clear()
        failures: list[BaseException] = []

        # Every set is retired before the first await: a caller waking during a close below
        # would otherwise lease one not yet reached.
        for inner in inners:
            inner.retired = True

        for inner in inners:
            try:
                await inner.client.close()

            except BaseException as error:  # nothing else would ever close the rest
                failures.append(error)

        if failures:
            raise failures[0]

    # ....................... #

    async def health(self) -> tuple[str, bool]:
        """The live inner client's answer, or ``("deferred", True)`` when there is none or
        its credentials are stale.

        Never calls the provider: a probe that held traffic until credentials were resolved
        would block the only path that resolves them. A stale set counts as none for the same
        reason: probing with it fails until a call resolves a new one. A probe the store
        rejects (:data:`REJECTION_CODES`) marks the set stale, as any call does; any other
        failure reports not ready.
        """

        inner = self._live

        if inner is None or inner.retired or self._is_stale(inner):
            return "deferred", True

        inner.users += 1

        try:
            # Probed here, not through S3Client.health(), which keeps only the error's text.
            async with inner.client.client() as c:
                await c.list_buckets()

        except Exception as error:
            self._note_rejection(inner, error)

            if self._is_stale(inner):
                return "deferred", True

            logger.debug("S3 health check failed", exc_info=True)
            return str(error), False

        finally:
            await self._release(inner)

        return "ok", True

    # ....................... #

    def _scope(self) -> AbstractAsyncContextManager[S3Client]:
        return self._use(None)

    # ....................... #

    def _url_lifetime(self, expires_in: timedelta) -> timedelta:
        """*expires_in* cut to the whole seconds the leased set has left: a URL dies with the
        credentials that signed it. Called inside the scope that holds the lease."""

        presign_expiry_seconds(expires_in)  # an out-of-range window refuses, not hidden by the cut
        hold = self._held.get()
        expires_at = hold.inner.expires_at if hold is not None else None

        if expires_at is None:
            return expires_in

        # Floored: the signer rounds a window up to whole seconds, past the set's expiry.
        left = timedelta(seconds=(expires_at - utcnow()) // timedelta(seconds=1))

        if left <= timedelta(0):  # no whole second left: the URL would be dead on arrival
            raise _unavailable()

        return min(expires_in, left)

    # ....................... #

    @asynccontextmanager
    async def _use(self, ctx: ExecutionContext | None) -> AsyncGenerator[S3Client]:
        if self._closed:
            raise exc.internal(_CLOSED)

        parent = self._held.get()

        if parent is not None and parent.open:
            # Leased again, so a task the scope started keeps the client past the scope's exit;
            # its own hold keeps its nested calls on that client once the parent's closes.
            inner = parent.inner

            # The scope keeps its set, so a set past its expiry refuses instead of switching.
            if _expired(inner):
                raise _unavailable()

            inner.users += 1

        elif ctx is None:
            raise exc.configuration(
                "DeferredS3Client resolves its credentials with the call's execution "
                "context: reach it through a storage port, or through bound(ctx)."
            )

        else:
            inner = await self._acquire(ctx)

        hold = _Hold(inner=inner)
        token = self._held.set(hold)

        try:
            async with inner.client.client():
                yield inner.client

        except Exception as error:
            self._note_rejection(inner, error)
            raise

        finally:
            hold.open = False

            # Closed from another context, as the loop closes an abandoned async generator,
            # the reset fails; the closed hold already keeps nested reuse off it.
            with suppress(ValueError):
                self._held.reset(token)

            await self._release(inner)

    # ....................... #

    async def _acquire(self, ctx: ExecutionContext) -> _Inner:
        while True:
            if self._closed:  # close() retired the set this caller waited for
                raise exc.internal(_CLOSED)

            inner = self._live

            if inner is None or self._is_stale(inner):
                inner = await self._lane.run(_RESOLVE, partial(self._resolve, ctx))

                # Handed over already dead: resolving again would only hand it over again.
                if _expired(inner):
                    raise _unavailable()

            # A set replaced between its resolution and here is left to drain, and one gone
            # stale meanwhile (an invalidate() while it resolved, say) is resolved again: this
            # caller has not leased it yet. Leases taken before keep draining on it.
            if not inner.retired and not inner.stale:
                inner.users += 1
                return inner

    # ....................... #

    def _is_stale(self, inner: _Inner) -> bool:
        if inner.stale or _expired(inner):  # never leased at its expiry, whatever the margin
            return True

        now = utcnow()

        if inner.expires_at is not None and inner.expires_at - now < self.refresh_margin:
            return True

        return self.refresh_after is not None and now - inner.resolved_at >= self.refresh_after

    # ....................... #

    async def _resolve(self, ctx: ExecutionContext) -> _Inner:
        epoch, rejections = self._epoch, self._rejections
        previous = self._live

        try:
            # The result serves every later caller, so the provider reads as the system: a
            # tenant-aware read inside it refuses instead of caching one caller's tenant.
            with ctx.inv_ctx.bind_identity():
                creds = await self.credentials(ctx)

            if creds is None:
                raise _unavailable()

        except Exception:
            # Resolution runs only once the current set is stale, which is never used again.
            await self._replace(previous, None)
            raise

        fingerprint = _fingerprint(creds)
        now = utcnow()

        if previous is not None and not previous.retired and previous.fingerprint == fingerprint:
            previous.expires_at = creds.expires_at
            previous.resolved_at = now
            # Invalidated, or rejected by the store, while the provider ran.
            previous.stale = epoch != self._epoch or rejections != self._rejections
            return previous

        client = S3Client()
        # Each rebuild is a connect site of its own, judged by the guard of the call's scope.
        await client.initialize(
            self.endpoint,
            creds.access_key_id,
            creds.secret_access_key,
            config=self.config,
            session_token=creds.session_token,
            transport_guard=transport_guard_of(ctx.deps),
            transport_target="forze_s3:DeferredS3Client",
        )

        if self._closed:  # closed while resolving: nothing would ever close this client
            await client.close()
            raise exc.internal(_CLOSED)

        inner = _Inner(
            client=client,
            fingerprint=fingerprint,
            expires_at=creds.expires_at,
            resolved_at=now,
            stale=epoch != self._epoch,  # invalidated while resolving, initialize included
        )
        await self._replace(previous, inner)

        return inner

    # ....................... #

    async def _replace(self, previous: _Inner | None, inner: _Inner | None) -> None:
        self._live = inner

        if previous is None or previous.retired:
            return

        previous.retired = True

        if previous.users:
            self._draining.add(previous)

        else:
            await previous.client.close()

    # ....................... #

    async def _release(self, inner: _Inner) -> None:
        inner.users -= 1

        if inner.users == 0 and inner in self._draining:
            self._draining.discard(inner)
            await inner.client.close()

    # ....................... #

    def _note_rejection(self, inner: _Inner, error: Exception) -> None:
        code = _rejection_code(error)

        if code is None:
            return

        if inner is self._live:  # a resolution running now must not hand it back as fresh
            self._rejections += 1

        if inner.stale:
            return

        inner.stale = True
        logger.warning(
            "S3 store rejected the storage credentials; they are resolved again on the next call",
            endpoint=self.endpoint,
            code=code,
        )


# ....................... #


@final
@attrs.define(slots=True, frozen=True, eq=False)
class _BoundDeferredS3Client(_ForwardingS3Client):
    """A :class:`DeferredS3Client` bound to one execution context."""

    owner: DeferredS3Client
    ctx: ExecutionContext

    # ....................... #

    def _scope(self) -> AbstractAsyncContextManager[S3Client]:
        return self.owner._use(self.ctx)

    def _url_lifetime(self, expires_in: timedelta) -> timedelta:
        return self.owner._url_lifetime(expires_in)

    # ....................... #

    async def health(self) -> tuple[str, bool]:
        return await self.owner.health()

    # ....................... #

    async def close(self) -> None:
        """Nothing: the :class:`DeferredS3Client` that made this view closes the clients."""
