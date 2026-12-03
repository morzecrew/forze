"""Generated FastAPI routes for storage buckets.

Projects the storage operations of a frozen registry (built with
:func:`forze_kits.aggregates.storage.build_storage_registry`) onto a user-owned
:class:`fastapi.APIRouter`. Transport shapes are fixed by the payloads —
multipart upload, JSON listing, raw-bytes download, key-addressed delete — and
``style`` only decides the paths/verbs: resource-style (``"rest"``) or
operation-named (``"rpc"``). Each route's ``operation_id`` is the registry
operation key verbatim.
"""

from forze_fastapi._compat import require_fastapi

require_fastapi()

# ....................... #

import re
from collections.abc import Awaitable, Callable, Coroutine, Mapping
from collections.abc import Set as AbstractSet
from datetime import UTC, datetime
from email.utils import format_datetime, parsedate_to_datetime
from functools import partial
from typing import Annotated, Any, Final, final

import attrs
from fastapi import APIRouter, Form, Request, Response, UploadFile
from fastapi.responses import StreamingResponse
from fastapi.routing import APIRoute
from pydantic import BaseModel
from starlette.formparsers import MultiPartException
from starlette.types import Message, Receive

from forze.application.contracts.storage import (
    RANGE_NOT_SATISFIABLE_CODE,
    RANGE_WHOLE_PAYLOAD_UNSUPPORTED_CODE,
    RangedDownload,
    StreamedDownload,
)
from forze.application.execution.context import ExecutionContextFactory
from forze.application.execution.operations import FrozenOperationRegistry
from forze.application.integrations.storage import attachment_content_disposition
from forze.base.exceptions import CoreException, exc
from forze.base.primitives import StrKeyNamespace
from forze_kits.aggregates.storage import (
    DownloadRangeArgs,
    ObjectHeadDTO,
    StorageKernelOp,
)

from ._attach import (
    OperationRunner,
    RouteBinding,
    RouteStyle,
    _operation_runner,  # pyright: ignore[reportPrivateUsage]
    attach_operation_routes,
    body_endpoint,
    require_input_type,
    resolve_namespace,
    validate_payload,
)

# ----------------------- #

DEFAULT_MAX_RANGE_BYTES: Final[int] = 16 * 1024 * 1024
"""Cap (16 MiB) on the bytes a single ``Range`` request buffers.

A ranged read returns its window as bytes (bounded memory, but still buffered), so a request for a
window wider than this is served **truncated** to the cap with a ``206`` whose ``Content-Range``
reports the actually-returned bytes — an RFC-7233-compliant partial the client re-requests from. A
plain (no-``Range``) download always streams, so this only bounds explicit range windows."""

# ----------------------- #

DEFAULT_MAX_UPLOAD_SIZE: Final[int] = 64 * 1024 * 1024
"""Default upload size cap (64 MiB) — a deliberate safe-by-default bound."""

_UPLOAD_CHUNK_SIZE: Final[int] = 1024 * 1024
"""Chunk size (1 MiB) for streaming uploads into memory under the cap."""

_DECIMAL: Final = re.compile(r"[0-9]+")
"""A position or length in a ``Range`` or ``Content-Length`` header: ASCII digits only."""

_SATURATED: Final[int] = 2**63
"""What a decimal past 19 digits reads as: larger than any object, so a range still resolves."""

# ....................... #


def _upload_too_large(max_size: int) -> Exception:
    """Over-cap rejection; ``validation`` is the closest kind (no 413 mapping)."""

    return exc.validation(
        f"Uploaded file exceeds the maximum allowed size of {max_size} bytes",
        code="upload_too_large",
        details={"max_upload_size": max_size},
    )


# ....................... #


_MAX_UPLOAD_ATTR: Final[str] = "__forze_max_upload_size__"
"""Endpoint attribute carrying the generated upload route's cap for :class:`_CappedUploadRoute`."""


class _BodyOverCap(MultiPartException):
    """Raised by a capped ``receive``.

    A ``MultiPartException``, so Starlette's multipart parser closes the part files it spooled
    before re-raising. Starlette and FastAPI rewrap it on the way out, so the route reads
    :attr:`_CappedReceive.passed` rather than the exception's type.
    """

    def __init__(self) -> None:
        super().__init__("The request body passed the upload cap.")


class _CappedReceive:
    """A ``receive`` raising :class:`_BodyOverCap` once the body passes *max_size* bytes."""

    __slots__ = ("max_size", "passed", "receive", "total")

    def __init__(self, receive: Receive, max_size: int) -> None:
        self.receive = receive
        self.max_size = max_size
        self.total = 0
        self.passed = False
        """Whether the body passed the cap: whatever the request raised after is the cap's."""

    async def __call__(self) -> Message:
        message = await self.receive()

        if message["type"] == "http.request":
            self.total += len(message.get("body", b""))

            if self.total > self.max_size:
                self.passed = True
                raise _BodyOverCap

        return message


class _CappedUploadRoute(APIRoute):
    """Route refusing a request body over the endpoint's cap before FastAPI parses it.

    FastAPI parses a multipart body, spooling its files to disk, before the endpoint runs, so
    a cap the endpoint checks bounds memory only. Here a declared ``Content-Length`` over the
    cap is refused before any byte is read, and a streamed body as soon as it passes the cap.
    """

    def get_route_handler(self) -> Callable[[Request], Coroutine[Any, Any, Response]]:
        handler = super().get_route_handler()
        max_size: int | None = getattr(self.endpoint, _MAX_UPLOAD_ATTR, None)

        if max_size is None:
            return handler

        async def capped(request: Request) -> Response:
            declared = request.headers.get("content-length")
            size = _decimal(declared) if declared is not None else None

            if size is not None and size > max_size:
                raise _upload_too_large(max_size)

            receive = _CappedReceive(request.receive, max_size)

            try:
                return await handler(Request(request.scope, receive))

            except Exception:
                if receive.passed:
                    raise _upload_too_large(max_size) from None

                raise

        return capped


# ....................... #


async def read_upload_capped(file: UploadFile, max_size: int | None) -> bytes:
    """Read an uploaded *file* into memory, refusing to buffer more than *max_size* bytes.

    The reader the generated upload route uses, for a hand-written multipart route (one whose
    upload takes extra parameters). Bytes are counted as they are read, 1 MiB at a time, so the
    client-declared size is never the guard and at most one chunk past the cap is held. It bounds
    memory, not disk: the multipart parser has already spooled the file (to disk past 1 MiB).

    :param file: The uploaded file.
    :param max_size: Cap in bytes; ``None`` reads the whole file uncapped.
    :returns: The file's bytes.
    :raises CoreException: A ``validation`` error coded ``upload_too_large``, with ``details``
        ``{"max_upload_size": max_size}``, when the file is larger than *max_size* (HTTP 422 under
        :func:`~forze_fastapi.register_exception_handlers`); a ``configuration`` error when
        *max_size* is negative.
    """

    if max_size is None:
        return await file.read()

    if max_size < 0:
        raise exc.configuration(f"max_size must be at least 0, got {max_size}")

    chunks: list[bytes] = []
    total = 0

    while chunk := await file.read(_UPLOAD_CHUNK_SIZE):
        total += len(chunk)

        if total > max_size:
            raise _upload_too_large(max_size)

        chunks.append(chunk)

    return b"".join(chunks)


# ....................... #


def _upload_endpoint(
    runner: OperationRunner,
    input_type: type[BaseModel] | None,
    op: str,
    *,
    max_upload_size: int | None,
) -> Callable[..., Awaitable[Any]]:
    """Multipart endpoint assembling the upload DTO from a file + form fields."""

    dto_type = require_input_type(input_type, op)

    if not {"filename", "data"} <= set(dto_type.model_fields):
        raise exc.configuration(
            f"Input type '{dto_type.__name__}' is not an upload payload "
            "(expected 'filename' and 'data' fields)"
        )

    async def endpoint(
        file: UploadFile,
        description: Annotated[str | None, Form()] = None,
        prefix: Annotated[str | None, Form()] = None,
    ) -> Any:
        payload = validate_payload(
            dto_type,
            {
                "filename": file.filename or "upload",
                "data": await read_upload_capped(file, max_upload_size),
                "description": description,
                "prefix": prefix,
            },
            op,
        )
        return await runner(payload)

    # The whole body is capped by the route before it is parsed (see _CappedUploadRoute).
    setattr(endpoint, _MAX_UPLOAD_ATTR, max_upload_size)

    return endpoint


# ....................... #


def _download_endpoint(
    runner: OperationRunner,
    input_type: type[BaseModel] | None,
    op: str,
) -> Callable[..., Awaitable[Any]]:
    """The **fully-buffered** download endpoint — ``attach_storage_routes(stream=False)``.

    This is the opt-out path: the default download route streams (see
    :func:`_streaming_download_endpoint`). Passes the ``{key}`` path verbatim and answers raw
    bytes. HTTP conditional and range requests are honored at the edge:

    - ``If-None-Match`` / ``If-Modified-Since`` matching the object answer
      **304 Not Modified** with an empty body (and the validators echoed back).
    - ``Range: bytes=start-end`` answers **206 Partial Content** with the
      sliced body and a ``Content-Range`` header; an unsatisfiable range answers
      **416** with a ``Content-Range: bytes */total``.

    Absent those headers the response is byte-identical to a plain **200** full
    download. The validators (ETag, Last-Modified) are derived from the
    downloaded bytes, so the route stays decoupled from the storage backend's
    own head call while remaining a faithful HTTP cache/range citizen.

    .. warning::
       The ``download`` operation returns the whole object in memory, so this route
       **fully buffers** it (a ``Range`` request slices the buffered bytes — it does not
       do a ranged backend fetch), and one large object can OOM the process. Prefer the
       default streaming route (``stream=True``); for the direct-fetch path serve
       :attr:`~forze_kits.aggregates.storage.StorageKernelOp.PRESIGN_DOWNLOAD` from a route of
       your own so the client
       fetches from the backend and the object never transits (or buffers in) the app process.
    """

    _ = input_type, op  # download takes a raw storage key; no DTO to derive

    async def endpoint(key: str, request: Request) -> Response:
        obj = await runner(key)

        body: bytes = obj.data
        etag = _strong_body_etag(body)
        base_headers = {
            "Content-Disposition": attachment_content_disposition(obj.filename),
            "ETag": etag,
            "Accept-Ranges": "bytes",
        }

        if _is_not_modified(request, etag):
            return Response(status_code=304, headers={"ETag": etag})

        range_header = request.headers.get("range")

        if range_header is not None:
            ranged = _ranged_response(
                body,
                obj.content_type,
                range_header,
                base_headers,
            )

            # ``None`` => the Range is malformed or names an unknown unit; per
            # RFC 7233 it is ignored and the full body is served (200 below).
            if ranged is not None:
                return ranged

        return Response(
            content=body,
            media_type=obj.content_type,
            headers=base_headers,
        )

    return endpoint


# ....................... #


def _strong_body_etag(body: bytes) -> str:
    """A strong ETag derived from the body bytes (MD5 hex, quoted).

    A body-MD5 is a byte-exact validator, so the quoted digest (no ``W/``
    prefix) is a **strong** ETag.
    """

    import hashlib

    return f'"{hashlib.md5(body, usedforsecurity=False).hexdigest()}"'  # nosec


# ....................... #


_IF_NONE_MATCH_ETAG_RE = re.compile(r'(?:^|,)\s*(?:W/)?("[^"]*")')
"""Match one list entity-tag (anchored at start/comma), capturing the quoted
opaque-tag. Anchoring avoids treating a malformed ``WW/"x"`` as weak ``"x"``."""


def _is_not_modified(request: Request, etag: str) -> bool:
    """Whether an ``If-None-Match`` request matches the current *etag*.

    ``If-Modified-Since`` is intentionally not body-derivable here (the route has
    no authoritative last-modified), so only ``If-None-Match`` drives the 304 at
    the edge; the storage port's ``download_if_changed`` covers time-based
    revalidation.
    """

    inm = request.headers.get("if-none-match")

    if inm is None:
        return False

    if inm.strip() == "*":
        return True

    # Per RFC 7232, If-None-Match is a comma-separated list of entity-tags, each
    # a (optionally weak ``W/``) quoted-string. The opaque-tag may itself contain
    # a comma, so extract the quoted tokens rather than splitting on ``,``. Weak
    # comparison: the ``W/`` prefix is dropped on the request side (this route's
    # own ETag is strong), leaving the quoted opaque-tag to compare.
    candidates = set(_IF_NONE_MATCH_ETAG_RE.findall(inm))

    return etag in candidates


# ....................... #


@final
@attrs.frozen
class _Unsatisfiable:
    """A well-formed byte range that does not overlap the body → 416.

    Distinct from ``None``, which marks an unparseable Range or unknown unit
    that RFC 7233 says to ignore (serve the full body, 200). Carries the
    complete length 416's ``Content-Range: bytes */<total>`` must report.
    """

    total: int


@final
@attrs.frozen
class _SuffixRange:
    """A ``bytes=-N`` range: the last *length* bytes, defined relative to the total."""

    length: int


# A parsed-but-unresolved range: an absolute window (``end`` open when the client wrote
# ``start-``), or a suffix. Only the suffix form needs the object's length to resolve.
_RangeSpec = tuple[int, int | None] | _SuffixRange


def _ranged_response(
    body: bytes,
    content_type: str,
    range_header: str,
    base_headers: Mapping[str, str],
) -> Response | None:
    """Build a 206/416 response for a single ``bytes=`` range over *body*.

    Returns ``None`` when *range_header* is not a parseable single ``bytes=``
    range (malformed syntax or an unknown unit); per RFC 7233 the caller then
    ignores the header and serves the full body. A well-formed range that does
    not overlap the body yields **416**.

    The body is in hand, so its length *is* the plaintext total (contrast the
    streaming route, which must ask the adapter — see :func:`_plaintext_total`).
    """

    parsed = _parse_byte_range(range_header, len(body))

    if parsed is None:
        return None

    if isinstance(parsed, _Unsatisfiable):
        headers = {**base_headers, "Content-Range": f"bytes */{parsed.total}"}
        return Response(status_code=416, headers=headers)

    start, end = parsed
    headers = {
        **base_headers,
        "Content-Range": f"bytes {start}-{end}/{len(body)}",
    }

    return Response(
        content=body[start : end + 1],
        status_code=206,
        media_type=content_type,
        headers=headers,
    )


def _decimal(text: str) -> int | None:
    """*text* as a non-negative integer, or ``None`` unless it is ASCII digits.

    ``str.isdigit`` also accepts digits ``int`` refuses (``"²"``), and a long enough run of
    digits trips the interpreter's conversion limit: either would surface as a 500. Past 19
    significant digits the value saturates, so an out-of-range position still answers 416
    or clamps.
    """

    if not _DECIMAL.fullmatch(text):
        return None

    # Leading zeros are valid padding, not magnitude: count the significant digits only.
    digits = text.lstrip("0") or "0"

    return int(digits) if len(digits) <= 19 else _SATURATED


def _parse_range_spec(range_header: str) -> _RangeSpec | None:
    """Parse a single ``bytes=`` range **syntactically** — no object size needed.

    Supports ``start-end``, ``start-`` (open-ended to EOF), and ``-suffix`` (last *suffix*
    bytes). Returns ``None`` for a malformed range or an unknown unit (multi-range,
    non-``bytes``, non-numeric positions) so the caller can ignore it and serve the full
    body per RFC 7233.

    Split from resolution deliberately: an absolute window is meaningful without knowing
    how long the object is, and the streaming route has no trustworthy length to hand
    (see :func:`_range_response`).
    """

    value = range_header.strip()

    if not value.startswith("bytes=") or "," in value:
        return None

    spec = value[len("bytes=") :].strip()
    first, _, last = spec.partition("-")

    if first == "":
        length = _decimal(last)

        return _SuffixRange(length=length) if length is not None else None

    start = _decimal(first)

    if start is None:
        return None

    if last == "":
        return start, None

    end = _decimal(last)

    return (start, end) if end is not None else None


def _resolve_range_spec(
    spec: _RangeSpec,
    total: int,
) -> tuple[int, int] | _Unsatisfiable | None:
    """Resolve a parsed *spec* against the object's **plaintext** *total*."""

    if isinstance(spec, _SuffixRange):
        # A zero-length suffix, or any suffix against an empty body, has no bytes to
        # serve (the latter would otherwise yield ``bytes 0--1/0``).
        if spec.length == 0 or total == 0:
            return _Unsatisfiable(total=total)

        return max(0, total - spec.length), total - 1

    start, last = spec

    if start >= total:
        return _Unsatisfiable(total=total)

    end = total - 1 if last is None else min(last, total - 1)

    return None if end < start else (start, end)


def _parse_byte_range(
    range_header: str,
    total: int,
) -> tuple[int, int] | _Unsatisfiable | None:
    """Parse and resolve a single ``bytes=start-end`` range against a known *total*."""

    spec = _parse_range_spec(range_header)

    return None if spec is None else _resolve_range_spec(spec, total)


# ....................... #


def _http_date(dt: datetime) -> str:
    """An RFC 1123 ``Last-Modified`` string for *dt*, normalized to UTC.

    ``format_datetime(usegmt=True)`` requires ``tzinfo is timezone.utc`` exactly — but a backend
    (e.g. S3 via botocore) hands back a UTC-equivalent tzinfo that isn't that singleton, and a mock
    may hand back a naive datetime. Normalize both to ``timezone.utc`` first.
    """

    aware = dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt
    return format_datetime(aware.astimezone(UTC), usegmt=True)


# ....................... #


def _not_modified_since(request: Request, last_modified: Any) -> bool:
    """Whether an ``If-Modified-Since`` request is satisfied by *last_modified*.

    ``If-None-Match`` (an entity tag) takes precedence and is handled separately; this covers the
    time-based fallback now that the route has an authoritative ``Last-Modified`` from ``head``.
    A malformed date, or a naive/aware mismatch, is treated as *not* matching (serve the body).
    """

    ims = request.headers.get("if-modified-since")

    if ims is None or last_modified is None:
        return False

    try:
        since = parsedate_to_datetime(ims)
        # Truncate to whole seconds: HTTP-date has no sub-second precision, so a fresher
        # last_modified within the same second must not spuriously 200.
        return int(last_modified.timestamp()) <= int(since.timestamp())
    except (TypeError, ValueError):
        return False


# ....................... #


def _is_conditional_hit(request: Request, etag: str, last_modified: Any) -> bool:
    """Whether a conditional request is satisfied and should answer **304**.

    ``If-None-Match`` (entity tag) takes precedence per RFC 7232; ``If-Modified-Since`` is the
    time fallback, consulted only when no ``If-None-Match`` is present. Called only for an
    object that exists, so ``If-None-Match: *`` matches even when the backend has no ETag
    (RFC 9110 §13.1.2); an empty *etag* matches no listed tag.
    """

    if _is_not_modified(request, etag):
        return True

    return request.headers.get("if-none-match") is None and _not_modified_since(
        request, last_modified
    )


# ....................... #


def _cache_validators(etag: str, last_modified: Any) -> dict[str, str]:
    """The ``ETag`` / ``Last-Modified`` response headers (*etag* already quoted, may be empty)."""

    validators: dict[str, str] = {}
    if etag:
        validators["ETag"] = etag
    if last_modified is not None:
        validators["Last-Modified"] = _http_date(last_modified)
    return validators


def streamed_download_response(streamed: StreamedDownload) -> StreamingResponse:
    """The generated download route's **200** streamed response, for a hand-written route.

    Carries ``Content-Disposition`` (RFC 6266-encoded from :attr:`StreamedDownload.filename`),
    ``ETag`` and ``Last-Modified`` from the stream's validators, ``Accept-Ranges``, and
    ``Content-Length`` when the plaintext size is known (chunked transfer otherwise). It does not
    answer conditional or ``Range`` requests.

    :param streamed: An opened stream, e.g. the ``stream`` of a stored-file ``download_stream``
        result; its chunks are consumed as the response is sent.
    :returns: The streaming response.
    """

    etag = f'"{streamed.etag}"' if streamed.etag else ""
    headers = {
        "Accept-Ranges": "bytes",
        "Content-Disposition": attachment_content_disposition(streamed.filename),
        **_cache_validators(etag, streamed.last_modified),
    }
    # Plaintext size known → Content-Length; unknown (encrypted) → chunked transfer.
    if streamed.size is not None:
        headers["Content-Length"] = str(streamed.size)

    return StreamingResponse(
        streamed.chunks,
        media_type=streamed.content_type,
        headers=headers,
    )


# ....................... #


def _streaming_download_endpoint(
    *,
    head_runner: OperationRunner,
    stream_runner: OperationRunner,
    range_runner: OperationRunner,
    max_range_bytes: int,
) -> Callable[..., Awaitable[Any]]:
    """Bounded-memory download endpoint — never buffers the whole object.

    A plain, unconditional ``GET`` runs a **single** governed operation (``download_stream``),
    whose result carries the cache validators (``ETag`` / ``Last-Modified``), so no separate
    ``head`` round-trip is needed. A conditional request (``If-None-Match`` / ``If-Modified-Since``)
    or a ``Range`` request first runs ``head`` — to answer **304** without a body, or to supply the
    validators alongside a backend range (**206**, bounded by :data:`DEFAULT_MAX_RANGE_BYTES`;
    **416** if unsatisfiable). ``ETag`` is the backend etag (for a client-side-encrypted object,
    over the stored ciphertext — an opaque-but-stable validator); ``Content-Length`` is set only
    when the plaintext size is known (absent → chunked transfer, e.g. an encrypted object).

    The ``head`` is used for the validators **only**, never to resolve the range: its ``size`` is
    the *stored* length, which is the ciphertext's on an encrypting route (see
    :func:`_range_response`).
    """

    async def endpoint(key: str, request: Request) -> Response:
        wants_range = request.headers.get("range") is not None
        wants_conditional = (
            request.headers.get("if-none-match") is not None
            or request.headers.get("if-modified-since") is not None
        )

        # Fast path: a plain download needs only download_stream — one governed op, validators
        # ride along on the result (no separate head).
        if not wants_range and not wants_conditional:
            return streamed_download_response(await stream_runner(key))

        head: ObjectHeadDTO = await head_runner(key)

        def read_range(start: int, end: int) -> Awaitable[RangedDownload]:
            return range_runner(DownloadRangeArgs(key=key, start=start, end=end))

        validated = await _validated_response(
            request,
            etag=head.etag,
            last_modified=head.last_modified,
            read_range=read_range,
            fallback_filename=key.rsplit("/", 1)[-1],
            max_range_bytes=max_range_bytes,
        )

        if validated is not None:
            return validated

        return streamed_download_response(await stream_runner(key))

    return endpoint


# ....................... #

_RangeReader = Callable[[int, int], Awaitable[RangedDownload]]
"""Reads the inclusive window ``(start, end)`` of one object, through its governed operation."""


async def _validated_response(
    request: Request,
    *,
    etag: str,
    last_modified: datetime | None,
    read_range: _RangeReader,
    fallback_filename: str,
    max_range_bytes: int,
) -> Response | None:
    """Answer a conditional (**304**) or ``Range`` (**206** / **416**) request from an object's
    validators, or ``None`` to serve the full streamed body.

    Shared by the storage and stored-file download routes. *etag* is the backend's, unquoted;
    *fallback_filename* names a range whose read resolved no filename.
    """

    quoted = f'"{etag}"' if etag else ""

    if _is_conditional_hit(request, quoted, last_modified):
        return Response(status_code=304, headers=_cache_validators(quoted, last_modified))

    range_header = request.headers.get("range")

    if range_header is None:
        return None

    # ``None`` => malformed/unknown-unit range (ignored per RFC 7233) or a whole-payload
    # encrypted object that can't be sliced → the caller serves the full streamed body.
    return await _range_response(
        range_header=range_header,
        base_headers={"Accept-Ranges": "bytes", **_cache_validators(quoted, last_modified)},
        read_range=read_range,
        fallback_filename=fallback_filename,
        max_range_bytes=max_range_bytes,
    )


# ....................... #


async def _plaintext_total(read_range: _RangeReader) -> int:
    """The object's plaintext length, from the only party that knows it — the adapter.

    A one-byte ranged read reports the object's full plaintext total
    (:attr:`~forze.application.contracts.storage.RangedDownload.total_size`), decrypted-length
    aware on an encrypting route. An empty object has no first byte, so its probe is itself
    unsatisfiable — and that *is* the answer (total 0).
    """

    try:
        probe = await read_range(0, 0)

    except CoreException as e:
        if e.code == RANGE_NOT_SATISFIABLE_CODE:
            return 0

        raise

    return probe.total_size


async def _range_response(
    *,
    range_header: str,
    base_headers: Mapping[str, str],
    read_range: _RangeReader,
    fallback_filename: str,
    max_range_bytes: int,
) -> Response | None:
    """Build a 206/416 response for a ``Range`` header, or ``None`` to serve the full body.

    Returns ``None`` when the range is malformed / an unknown unit (ignore per RFC 7233) or when the
    object is whole-payload encrypted (can't be sliced) — the caller then streams the full body.

    Deliberately does **not** take the ``head``: a range is defined against the object's
    *plaintext* length, and ``head.size`` is the **stored** length — on a client-side-encrypting
    route, the ciphertext's. Resolving against it would hand a ``bytes=-N`` suffix a start of
    ``ciphertext_size - N`` and serve a shifted window (with a plausible-looking ``Content-Range``),
    and would draw the 416 boundary in the wrong place. Only the adapter knows the plaintext
    total, so the route asks it for exactly the two things it cannot derive: where a suffix begins,
    and where the object ends. An absolute ``start-end`` / ``start-`` window needs neither — the
    adapter clamps ``end`` to the plaintext end and refuses a start past it — so it costs no extra
    round-trip, which keeps the common (media-player) path at the same cost as before.
    """

    spec = _parse_range_spec(range_header)

    if spec is None:
        return None

    try:
        window = await _resolve_window(spec, read_range)

        if window is None:
            return None

        if isinstance(window, _Unsatisfiable):
            return _unsatisfiable_response(base_headers, window.total)

        start, open_end = window
        # Cap the buffered window; a wider request is served truncated (a valid partial the client
        # re-requests from) rather than buffering an unbounded slice. An open-ended ``start-`` has
        # no end of its own, so the cap *is* its end (the adapter clamps it to the object's).
        capped = start + max_range_bytes - 1
        end = capped if open_end is None else min(open_end, capped)

        ranged = await read_range(start, end)

    except CoreException as e:
        if e.code == RANGE_WHOLE_PAYLOAD_UNSUPPORTED_CODE:
            return None  # can't slice a whole-payload envelope → stream the full body instead

        if e.code == RANGE_NOT_SATISFIABLE_CODE:
            # The start is past the plaintext end — where that is, only the adapter knew.
            return _unsatisfiable_response(base_headers, await _plaintext_total(read_range))

        raise

    return Response(
        content=ranged.data,
        status_code=206,
        media_type=ranged.content_type,
        headers={
            **base_headers,
            "Content-Range": ranged.content_range,
            "Content-Length": str(len(ranged.data)),
            # Same filename source as the full streamed download (see streamed_download_response),
            # so a Range and a full GET advertise the same Content-Disposition. Fall back to the
            # caller's name (the key basename) if the read resolved none.
            "Content-Disposition": attachment_content_disposition(
                ranged.filename or fallback_filename
            ),
        },
    )


async def _resolve_window(
    spec: _RangeSpec,
    read_range: _RangeReader,
) -> tuple[int, int | None] | _Unsatisfiable | None:
    """Resolve a parsed range *spec* to a concrete ``(start, end | None)`` window."""

    if not isinstance(spec, _SuffixRange):
        return spec

    return _resolve_range_spec(spec, await _plaintext_total(read_range))


def _unsatisfiable_response(base_headers: Mapping[str, str], total: int) -> Response:
    """The 416 for a range that does not overlap the object's *total* plaintext bytes."""

    return Response(
        status_code=416,
        headers={**base_headers, "Content-Range": f"bytes */{total}"},
    )


# ....................... #


def _head_endpoint(
    runner: OperationRunner,
    input_type: type[BaseModel] | None,
    op: str,
) -> Callable[..., Awaitable[Any]]:
    """HTTP ``HEAD`` endpoint answering an object's metadata as headers, no body.

    Mirrors the headers a ``GET`` would carry — ``Content-Type`` / ``Content-Length`` /
    ``ETag`` / ``Last-Modified`` / ``Accept-Ranges`` — from the ``head`` operation. The
    ``Content-Length`` is the **stored** object size (for a client-side-encrypted object that is
    the ciphertext length; the streamed ``GET`` decrypts and uses chunked transfer instead).
    """

    _ = input_type, op  # head takes a raw storage key; no DTO to derive

    async def endpoint(key: str) -> Response:
        head: ObjectHeadDTO = await runner(key)

        headers = {
            "Accept-Ranges": "bytes",
            # A HEAD body is empty, so set Content-Length explicitly to the object size (Starlette
            # would otherwise report 0 for the empty body).
            "Content-Length": str(head.size),
        }
        if head.etag:
            headers["ETag"] = f'"{head.etag}"'
        if head.last_modified is not None:
            headers["Last-Modified"] = _http_date(head.last_modified)

        return Response(status_code=200, media_type=head.content_type, headers=headers)

    return endpoint


# ....................... #


def _delete_endpoint(
    runner: OperationRunner,
    input_type: type[BaseModel] | None,
    op: str,
) -> Callable[..., Awaitable[Any]]:
    """Endpoint passing the ``{key}`` path verbatim to a void operation."""

    _ = input_type, op  # delete takes a raw storage key; no DTO to derive

    async def endpoint(key: str) -> None:
        await runner(key)

    return endpoint


# ....................... #

_KEY: Mapping[str, str] = {
    "key": "The object's key, as the upload or listing returned it; it may contain slashes."
}
"""Parameter description of the key-addressed routes."""

_REST_BINDINGS: Mapping[str, RouteBinding] = {
    StorageKernelOp.UPLOAD: RouteBinding(
        method="POST",
        path="",
        build=partial(_upload_endpoint, max_upload_size=DEFAULT_MAX_UPLOAD_SIZE),
        route_class=_CappedUploadRoute,
        status_code=201,
    ),
    StorageKernelOp.LIST: RouteBinding(method="POST", path="/list", build=body_endpoint),
    # ``:path`` lets keys carry prefix slashes (folder-like namespaces).
    StorageKernelOp.DOWNLOAD: RouteBinding(
        method="GET",
        path="/{key:path}",
        build=_download_endpoint,
        param_descriptions=_KEY,
    ),
    # HEAD mirrors the GET download resource (same path) — metadata headers, no body.
    StorageKernelOp.HEAD: RouteBinding(
        method="HEAD",
        path="/{key:path}",
        build=_head_endpoint,
        param_descriptions=_KEY,
    ),
    StorageKernelOp.DELETE: RouteBinding(
        method="DELETE",
        path="/{key:path}",
        build=_delete_endpoint,
        status_code=204,
        param_descriptions=_KEY,
    ),
    # Presigned & multipart ops are all JSON-body POSTs (the key/session ride
    # the body, not the path, so they never collide with the ``/{key:path}``
    # catch-alls and the slash-bearing keys stay safe). The presign/multipart-
    # begin ops are command ops, so an app can bind ``AuthnRequired``/authz on
    # them — see :func:`attach_storage_routes`'s authz note.
    StorageKernelOp.PRESIGN_UPLOAD: RouteBinding(
        method="POST", path="/presign/upload", build=body_endpoint
    ),
    StorageKernelOp.BEGIN_UPLOAD: RouteBinding(
        method="POST", path="/uploads", build=body_endpoint, status_code=201
    ),
    StorageKernelOp.PRESIGN_PART: RouteBinding(
        method="POST", path="/uploads/parts/url", build=body_endpoint
    ),
    StorageKernelOp.LIST_PARTS: RouteBinding(
        method="POST", path="/uploads/parts", build=body_endpoint
    ),
    StorageKernelOp.COMPLETE_UPLOAD: RouteBinding(
        method="POST", path="/uploads/complete", build=body_endpoint
    ),
    StorageKernelOp.ABORT_UPLOAD: RouteBinding(
        method="POST", path="/uploads/abort", build=body_endpoint, status_code=204
    ),
}
"""Resource-style bindings per storage kernel operation."""

_RPC_BINDINGS: Mapping[str, RouteBinding] = {
    StorageKernelOp.UPLOAD: RouteBinding(
        method="POST",
        path=f"/{StorageKernelOp.UPLOAD.value}",
        build=partial(_upload_endpoint, max_upload_size=DEFAULT_MAX_UPLOAD_SIZE),
        route_class=_CappedUploadRoute,
    ),
    StorageKernelOp.LIST: RouteBinding(
        method="POST",
        path=f"/{StorageKernelOp.LIST.value}",
        build=body_endpoint,
    ),
    # Download stays GET — bytes responses should be linkable and cacheable; the
    # key rides the path tail in both styles since it is not a JSON payload.
    StorageKernelOp.DOWNLOAD: RouteBinding(
        method="GET",
        path=f"/{StorageKernelOp.DOWNLOAD.value}/{{key:path}}",
        build=_download_endpoint,
        param_descriptions=_KEY,
    ),
    # HEAD mirrors the GET download resource (same path) — metadata headers, no body.
    StorageKernelOp.HEAD: RouteBinding(
        method="HEAD",
        path=f"/{StorageKernelOp.DOWNLOAD.value}/{{key:path}}",
        build=_head_endpoint,
        param_descriptions=_KEY,
    ),
    StorageKernelOp.DELETE: RouteBinding(
        method="DELETE",
        path=f"/{StorageKernelOp.DELETE.value}/{{key:path}}",
        build=_delete_endpoint,
        status_code=204,
        param_descriptions=_KEY,
    ),
    # JSON-body POSTs named after their operation; the key/session ride the body.
    StorageKernelOp.PRESIGN_UPLOAD: RouteBinding(
        method="POST",
        path=f"/{StorageKernelOp.PRESIGN_UPLOAD.value}",
        build=body_endpoint,
    ),
    StorageKernelOp.BEGIN_UPLOAD: RouteBinding(
        method="POST",
        path=f"/{StorageKernelOp.BEGIN_UPLOAD.value}",
        build=body_endpoint,
    ),
    StorageKernelOp.PRESIGN_PART: RouteBinding(
        method="POST",
        path=f"/{StorageKernelOp.PRESIGN_PART.value}",
        build=body_endpoint,
    ),
    StorageKernelOp.LIST_PARTS: RouteBinding(
        method="POST",
        path=f"/{StorageKernelOp.LIST_PARTS.value}",
        build=body_endpoint,
    ),
    StorageKernelOp.COMPLETE_UPLOAD: RouteBinding(
        method="POST",
        path=f"/{StorageKernelOp.COMPLETE_UPLOAD.value}",
        build=body_endpoint,
    ),
    StorageKernelOp.ABORT_UPLOAD: RouteBinding(
        method="POST",
        path=f"/{StorageKernelOp.ABORT_UPLOAD.value}",
        build=body_endpoint,
        status_code=204,
    ),
}
"""Operation-named bindings per storage kernel operation (REST verbs; the
slash-bearing key rides the path tail since it is not a JSON field)."""


# ....................... #


def _bindings(
    style: RouteStyle,
    max_upload_size: int | None,
) -> Mapping[str, RouteBinding]:
    """Pick the style's binding table, rebinding upload to the requested cap."""

    base = _REST_BINDINGS if style == "rest" else _RPC_BINDINGS

    if max_upload_size == DEFAULT_MAX_UPLOAD_SIZE:
        return base

    return {
        **base,
        StorageKernelOp.UPLOAD: attrs.evolve(
            base[StorageKernelOp.UPLOAD],
            build=partial(_upload_endpoint, max_upload_size=max_upload_size),
        ),
    }


# ....................... #


def _with_streaming_download(
    bindings: Mapping[str, RouteBinding],
    *,
    registry: FrozenOperationRegistry,
    ns: StrKeyNamespace,
    ctx_dep: ExecutionContextFactory,
    max_range_bytes: int,
) -> Mapping[str, RouteBinding]:
    """Swap the buffered DOWNLOAD binding for the bounded-memory streaming endpoint.

    Needs the ``head`` / ``download_stream`` / ``download_range`` ops in the registry (built by
    ``build_storage_registry``). If any is absent — an older registry that predates them — the
    buffered download is kept, so enabling ``stream`` stays safe on any registry.
    """

    catalog = registry.catalog()
    stream_ops = (
        StorageKernelOp.HEAD,
        StorageKernelOp.DOWNLOAD_STREAM,
        StorageKernelOp.DOWNLOAD_RANGE,
    )

    if StorageKernelOp.DOWNLOAD not in bindings or any(
        ns.key(op) not in catalog for op in stream_ops
    ):
        return bindings

    def build(
        runner: OperationRunner, input_type: type[BaseModel] | None, op: str
    ) -> Callable[..., Awaitable[Any]]:
        _ = runner, input_type, op  # the key rides the path; head/stream/range run the body
        return _streaming_download_endpoint(
            head_runner=_operation_runner(registry, ns.key(StorageKernelOp.HEAD), ctx_dep),
            stream_runner=_operation_runner(
                registry, ns.key(StorageKernelOp.DOWNLOAD_STREAM), ctx_dep
            ),
            range_runner=_operation_runner(
                registry, ns.key(StorageKernelOp.DOWNLOAD_RANGE), ctx_dep
            ),
            max_range_bytes=max_range_bytes,
        )

    return {
        **bindings,
        StorageKernelOp.DOWNLOAD: attrs.evolve(bindings[StorageKernelOp.DOWNLOAD], build=build),
    }


# ....................... #


def attach_storage_routes(
    router: APIRouter,
    *,
    registry: FrozenOperationRegistry,
    ns: StrKeyNamespace | None = None,
    ctx_dep: ExecutionContextFactory,
    style: RouteStyle,
    include: AbstractSet[StorageKernelOp | str] | None = None,
    max_upload_size: int | None = DEFAULT_MAX_UPLOAD_SIZE,
    resource: str | None = None,
    path_overrides: Mapping[StorageKernelOp | str, str] | None = None,
    stream: bool = True,
    max_range_bytes: int = DEFAULT_MAX_RANGE_BYTES,
    exclude_none: bool = True,
) -> APIRouter:
    """Attach the registered storage operations under *ns* to *router*.

    One route per registered :class:`StorageKernelOp`. Transport shapes are the
    same in both styles — multipart upload (file plus optional
    ``description``/``prefix`` form fields), the listing DTO as JSON body, the
    object bytes back with content type and a ``Content-Disposition`` filename,
    and a void delete (204); keys may contain slashes. Each route's
    ``operation_id`` is the operation key verbatim (e.g. ``files.upload``).
    With ``style="rest"``, ``upload`` targets the router's prefix root — give
    the router (or ``include_router``) a prefix.

    **Direct & resumable uploads.** When the registry holds the presigned-URL /
    multipart ops, this also attaches their JSON-body POST routes
    (``style="rest"`` paths shown; ``rpc`` uses operation-named paths):

    - ``POST /presign/upload`` → a presigned PUT URL + headers (write grant).
    - ``POST /uploads`` (201) → a multipart session ``{key, upload_id, ...}``.
    - ``POST /uploads/parts/url`` → a presigned PUT URL for one part.
    - ``POST /uploads/parts`` → the parts already uploaded (resume).
    - ``POST /uploads/complete`` → the assembled object's :class:`ObjectHead`.
    - ``POST /uploads/abort`` (204).

    The browser/Uppy flow: begin → request part URLs → ``PUT`` parts directly
    (in parallel, app out of the data path) → complete. The client round-trips
    the session ``upload_id`` and the part list back to the app.

    ``presign_download`` gets no route: it is marked sensitive (its result is a
    bearer credential), so generated routes refuse it. Serve it from a route of
    your own, with ``AuthnRequired`` and object-level authorization bound on the
    operation in the registry; naming it in *include* is a configuration error.

    **Authz posture.** These endpoints SHOULD sit behind authn/authz: minting an
    upload URL (or beginning a multipart session) **grants write to a key**, so
    treat them like the ``deactivate`` route — ship them guarded. Because
    ``presign_upload`` and every multipart-session op are *command* ops, an app
    can bind ``AuthnRequired`` + authz hooks on them in its registry (and they
    surface as protected under ``apply_openapi_security``). The minted URL is a
    **bearer credential**: it appears in the response body the client needs but
    is never logged (the access-log middleware logs only request
    path/status/duration, never the response body) — prefer short
    ``expires_in`` windows.

    A presign/multipart op on a **client-side-encrypting** route raises (the
    adapter refuses — the app never sees the bytes, so it cannot encrypt them);
    that error propagates cleanly through ``run_operation`` to an error status.
    Server-side (SSE/CMEK) encryption is transparent and does **not** refuse.

    Args:
        router (APIRouter): A plain FastAPI router the caller owns.
        registry (FrozenOperationRegistry): Frozen registry holding the storage
            operations.
        ns (StrKeyNamespace | None): Namespace the operations were registered under
            (e.g. ``spec.default_namespace``). Mutually exclusive with *resource* —
            provide exactly one.
        ctx_dep (ExecutionContextFactory): Factory yielding the current execution
            context per request.
        style (RouteStyle): ``"rest"`` for resource paths (``POST ""`` 201,
            ``POST /list``, ``GET /{key}``, ``DELETE /{key}``) or ``"rpc"`` for
            operation-named paths (``POST /upload``, ``POST /list``,
            ``GET /download/{key}``, ``DELETE /delete/{key}``).
        include (AbstractSet | None): Optional narrowing to a subset of kernel
            operations; including an operation the registry lacks is a configuration
            error.
        max_upload_size (int | None): Cap in bytes on the whole multipart request body,
            enforced before the body is parsed: a declared ``Content-Length`` over it is
            refused before any byte is read, and a streamed body once it passes it.
            Defaults to :data:`DEFAULT_MAX_UPLOAD_SIZE` (64 MiB); requests over the cap
            answer a 422 ``upload_too_large`` before the operation runs. ``None`` disables
            the cap.
        resource (str | None): Convenience alternative to *ns* — a prefix string the
            namespace is built from; must equal the prefix the operations were
            registered under. Mutually exclusive with *ns* — provide exactly one.
        path_overrides (Mapping | None): Optional per-operation route-path replacements
            (keyed like *include*); only the path changes, the ``operation_id`` stays
            verbatim. An override must bind exactly the default path's ``{key:path}``
            placeholder where present.
        stream (bool): When ``True`` (default) the ``GET`` download route streams the object
            in bounded memory (``StreamingResponse``) and serves ``Range`` via a real
            backend-ranged fetch, using the ``head`` / ``download_stream`` / ``download_range``
            ops (built by ``build_storage_registry``). It never buffers the whole object, so a
            large object can't OOM the process. ``ETag`` / ``Last-Modified`` come from the
            backend ``head`` (for a client-side-encrypted object the ``ETag`` is over the stored
            ciphertext); ``Content-Length`` is omitted (chunked transfer) when the plaintext size
            is unknown (encrypted). ``False`` keeps the legacy fully-buffered download. Falls back
            to buffered automatically if the registry lacks the streaming ops.
        max_range_bytes (int): Cap on the bytes a single ``Range`` request buffers (default
            :data:`DEFAULT_MAX_RANGE_BYTES`, 16 MiB). A wider window is served truncated with a
            ``206`` whose ``Content-Range`` reports the actual bytes (an RFC-7233 partial the
            client re-requests). Only meaningful when *stream* is ``True``; a value ``< 1`` is a
            configuration error (it would reverse the range window) rejected at wiring.

    Returns:
        APIRouter: The same *router*, for chaining.

    Raises:
        CoreException: On a configuration error — an unknown *include*/override
            operation, both or neither of *ns*/*resource*, or a path override that
            drops or adds a placeholder.
    """

    if stream and max_range_bytes < 1:
        # The range cap is used as ``start + max_range_bytes - 1``; a value < 1 would reverse the
        # window (``end < start``) and reject an otherwise-valid range. Reject the misconfiguration
        # at wiring rather than at request time.
        raise exc.configuration(
            f"max_range_bytes must be at least 1, got {max_range_bytes}",
        )

    if max_upload_size is not None and max_upload_size < 0:
        raise exc.configuration(f"max_upload_size must be at least 0, got {max_upload_size}")

    resolved_ns = resolve_namespace(ns, resource)
    bindings = _bindings(style, max_upload_size)

    if stream:
        bindings = _with_streaming_download(
            bindings,
            registry=registry,
            ns=resolved_ns,
            ctx_dep=ctx_dep,
            max_range_bytes=max_range_bytes,
        )

    return attach_operation_routes(
        router,
        registry=registry,
        ns=resolved_ns,
        ctx_dep=ctx_dep,
        bindings=bindings,
        include=include,
        path_overrides=path_overrides,
        exclude_none=exclude_none,
        skip_unregistered=True,
    )
