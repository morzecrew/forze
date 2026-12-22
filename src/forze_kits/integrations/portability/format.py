"""The archive's on-disk shape: canonical JSONL rows, compressed files, streamed checksums.

Everything here is bounded-memory and deterministic. A row is written the instant it is produced
(one chunk in flight per plane, the ``reencrypt_objects`` discipline), the file's checksum is
accumulated over the *compressed* bytes as they are written rather than by re-reading, and no codec
carries a timestamp — so the same corpus exported twice yields byte-identical files, which is what
lets an operator diff two archives and a re-export stand in as an equality observable.

The codec is one of :data:`Compression`, chosen once per archive and recorded in the manifest.
``gzip`` is stdlib and always available; ``zstd`` needs the optional ``zstandard`` extra and fails
closed with a clear error naming it; ``none`` stores rows uncompressed (debugging, or already-tiny
archives). Blobs are always raw regardless — they are usually already-compressed media.
"""

from __future__ import annotations

import gzip
import hashlib
import io
import os
import stat
from collections.abc import AsyncGenerator, AsyncIterator, Iterator
from pathlib import Path, PurePosixPath
from typing import Any, BinaryIO, Final, Literal, Protocol, cast

import attrs
import orjson

from forze.base.exceptions import exc
from forze.base.primitives import JsonDict

from ._crypt import ArchiveCipher

# ----------------------- #

Compression = Literal["gzip", "zstd", "none"]
"""Codec for the JSONL data files, declared in the manifest so an importer fails closed on one it
lacks. ``gzip`` (stdlib, always readable), ``zstd`` (optional ``zstandard`` extra, faster + tighter),
``none`` (uncompressed)."""

_DATA_SUFFIX: Final[dict[str, str]] = {
    "gzip": ".jsonl.gz",
    "zstd": ".jsonl.zst",
    "none": ".jsonl",
}
"""The extension a data file carries under each codec — the codec is visible in the file name, and
an importer strips the right one to recover the spec/kind it names."""

_ZSTD_LEVEL: Final = 10
"""A middle zstd level: well past gzip on ratio, still fast. Fixed so an archive is reproducible."""

_CANONICAL: Final = orjson.OPT_SORT_KEYS | orjson.OPT_APPEND_NEWLINE
"""Sorted keys + trailing newline: one canonical JSONL line per row, stable across processes.

No ``default`` — a value orjson cannot serialize is a bug in the caller's ``mode="json"`` encode,
and it must raise here rather than be silently stringified into the artifact (the ``default=str``
memory-address trap that a fingerprint or an archive can never afford)."""

_GZIP_MTIME: Final = 0
"""Pin the gzip header timestamp so an archive is a pure function of its rows."""


# ....................... #


def data_suffix(compression: Compression) -> str:
    """The file extension a JSONL data file carries under *compression*."""

    return _DATA_SUFFIX[compression]


# ....................... #


def _require_zstd() -> Any:
    """The ``zstandard`` module, or a clear refusal naming the extra it needs.

    zstd is an optional codec: an archive that declares it is unreadable — and an export that asks
    for it unproduceable — without the ``zstandard`` wheel. Fail closed with the install line rather
    than an opaque ``ModuleNotFoundError`` three frames down. Typed ``Any``: the module ships no
    stubs, and it is the single deliberate escape hatch this file allows.
    """

    try:
        import zstandard
    except ImportError as error:  # pragma: no cover - exercised only where the extra is absent
        raise exc.precondition(
            "This archive is zstd-compressed, but the 'zstd' extra is not installed. Install "
            "forze[zstd] (or `pip install zstandard`) to read or write it, or use gzip."
        ) from error

    return zstandard


# ....................... #


class _ByteSink(Protocol):
    """The write side of a codec layer: canonical bytes in, flushed and closed when the file is done.

    gzip's ``GzipFile``, zstd's stream writer, the raw :class:`_HashingSink` (the ``none`` codec), and
    the ``FZEc`` sealing sink all satisfy it — so :func:`_open_compressor` returns one concrete type
    instead of ``Any``, and a compressor can be handed one as its fileobj.
    """

    def write(self, data: bytes, /) -> int: ...

    def flush(self) -> None: ...

    def close(self) -> None: ...


# ....................... #


class _Hasher(Protocol):
    """The slice of a hashlib digest this file uses: feed the running hash, read it as hex.

    A structural type rather than the private ``hashlib._Hash`` — ``hashlib.sha256()`` satisfies it,
    and the sinks below carry it without reaching into a private name."""

    def update(self, data: bytes, /) -> None: ...

    def hexdigest(self) -> str: ...


# ....................... #


@attrs.define
class _HashingSink:
    """A binary sink that mirrors every byte into running SHA-256 and SHA-384 digests, and a size.

    Wrapping the *compressed* stream means the digests are of the file exactly as it lands on disk,
    so a reader can verify the bytes it holds without decompressing them first — and the hashes
    cost one pass, not a re-read of what was just written.
    """

    raw: BinaryIO
    digest: _Hasher = attrs.field(factory=hashlib.sha256, init=False)
    digest384: _Hasher = attrs.field(factory=hashlib.sha384, init=False)
    size: int = attrs.field(default=0, init=False)

    def write(self, data: bytes) -> int:
        self.digest.update(data)
        self.digest384.update(data)
        self.size += len(data)
        return self.raw.write(data)

    def flush(self) -> None:
        self.raw.flush()

    def close(self) -> None:
        self.raw.close()


# ....................... #


def _open_compressor(sink: _ByteSink, compression: Compression) -> _ByteSink:
    """The writable codec layer wrapping *sink*, or the sink itself for ``none``.

    *sink* is the hashing sink, or — when the archive is encrypted — the sealing sink that wraps it,
    so the compressed bytes are sealed before they are hashed and land on disk. ``closefd=False`` on
    the zstd writer, and gzip's own not-closing-the-fileobj behavior, both leave the underlying sink
    for :class:`JsonlWriter` to close once.
    """

    if compression == "gzip":
        return gzip.GzipFile(fileobj=sink, mode="wb", mtime=_GZIP_MTIME)

    if compression == "zstd":
        return _require_zstd().ZstdCompressor(level=_ZSTD_LEVEL).stream_writer(sink, closefd=False)

    return sink


# ....................... #


@attrs.define
class JsonlWriter:
    """Stream canonical-JSON rows into one compressed file, tracking the row count and file digest.

    Use as a context manager; :attr:`sha256` and :attr:`rows` are final only after it closes. The
    codec is fixed for the file's lifetime and shared across the whole archive. When *cipher* is set
    the compressed bytes are sealed (``FZEc``) before the digest and disk, and the digest is over the
    *ciphertext* — what actually lands on disk and what import verifies before decrypting.
    """

    path: Path
    compression: Compression = attrs.field(default="gzip", kw_only=True)
    cipher: ArchiveCipher | None = attrs.field(default=None, kw_only=True)
    base_aad: str = attrs.field(default="", kw_only=True)
    """The archive-relative path, bound into every sealed frame so a frame cannot be moved to
    another file. Required (and matched on read) whenever *cipher* is set."""

    rows: int = attrs.field(default=0, init=False)
    _content_acc: int = attrs.field(default=0, init=False)
    _sink: _HashingSink | None = attrs.field(default=None, init=False)
    _sealing: Any = attrs.field(default=None, init=False)
    _stream: _ByteSink | None = attrs.field(default=None, init=False)

    def __enter__(self) -> JsonlWriter:
        # A fresh context is a fresh file: the row count and content accumulator must
        # not leak from a previous run of the same writer instance.
        self.rows = 0
        self._content_acc = 0
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._sink = _HashingSink(self.path.open("wb"))

        inner: _ByteSink = self._sink
        if self.cipher is not None:
            self._sealing = self.cipher.sealing_sink(self._sink, base_aad=self.base_aad)
            inner = self._sealing

        self._stream = _open_compressor(inner, self.compression)
        return self

    def write(self, row: JsonDict) -> None:
        if self._stream is None:  # pragma: no cover - misuse outside the context manager
            raise exc.internal("JsonlWriter written to before entering its context")

        data = orjson.dumps(row, option=_CANONICAL)

        if self.cipher is None:
            # Order-independent multiset digest of the canonical row bytes: per-row
            # SHA-256 summed mod 2^256, so the same rows in any order — or a re-export
            # whose cursor walked differently — yield the same content digest, while the
            # file digest (compression, order) may differ. O(1) memory; a duplicated row
            # changes the sum, so multiplicity counts. Never computed for a sealed file:
            # a plaintext-derived digest in the plaintext manifest would let anyone
            # confirm a guessed row set against the ciphertext.
            self._content_acc = (
                self._content_acc + int.from_bytes(hashlib.sha256(data).digest())
            ) % (1 << 256)

        self._stream.write(data)
        self.rows += 1

    def __exit__(self, *_: object) -> None:
        # Close in stack order: the compressor flushes its trailer into the sealing sink (or the
        # hashing sink), the sealing sink then seals its final ``FZEc`` frame into the hashing sink,
        # and the hashing sink writes it to disk. A layer is the same object as the one below it only
        # for the ``none`` codec / no-cipher, so guard each close against a double.
        if (
            self._stream is not None
            and self._stream is not self._sealing
            and self._stream is not self._sink
        ):
            self._stream.close()

        if self._sealing is not None:
            self._sealing.close()

        if self._sink is not None:
            self._sink.close()

    @property
    def sha256(self) -> str:
        if self._sink is None:  # pragma: no cover - misuse
            raise exc.internal("JsonlWriter digest read before any write")

        return self._sink.digest.hexdigest()

    @property
    def sha384(self) -> str:
        """Format-3 security digest (``sha384:<hex>``) of the file as stored."""

        if self._sink is None:  # pragma: no cover - misuse
            raise exc.internal("JsonlWriter digest read before any write")

        return "sha384:" + self._sink.digest384.hexdigest()

    @property
    def size(self) -> int:
        """Format-3 exact byte length of the file as stored."""

        if self._sink is None:  # pragma: no cover - misuse
            raise exc.internal("JsonlWriter size read before any write")

        return self._sink.size

    @property
    def content_digest(self) -> str | None:
        """Order-independent multiset digest of the rows written (64 hex chars).

        Equal for two files carrying the same rows regardless of row order, compression
        or platform — the *logical* identity ``compare_content`` checks, where
        :attr:`sha256` is the *byte* identity only a pinned environment reproduces. Not a
        plain SHA-256 and not an integrity check: file verification stays on
        :attr:`sha256`. ``None`` for a sealed file — a plaintext-derived digest in the
        plaintext manifest would let anyone confirm a guessed row set against the
        ciphertext."""

        return None if self.cipher is not None else f"{self._content_acc:064x}"


# ....................... #


def file_sha256(path: Path) -> str:
    """SHA-256 of a file's bytes, read in bounded chunks."""

    digest = hashlib.sha256()

    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)

    return digest.hexdigest()


# ....................... #


def archive_path(src: Path, relative: str) -> Path:
    """The file a manifest path names, confined to the archive directory *src*.

    A manifest path is relative, ``/``-separated and canonical — no empty, ``.`` or ``..``
    segment — which is the only form the exporter writes. Resolved, it must land exactly where
    it reads, so no component below *src* is a link; and a path that exists must be a regular
    file, so a device or a pipe is never opened as data. Every file an import reads comes
    through here, so one archive cannot reach a file outside itself.

    :param src: The archive directory.
    :param relative: The path as the manifest records it.
    :returns: The file under the resolved *src*; it may not exist yet, which
        :func:`verify_file` reports.
    :raises CoreException: ``precondition`` when the path is not a plain relative path, passes
        through a link, or names something other than a regular file.
    """

    pure = PurePosixPath(relative)

    if (
        "\x00" in relative
        or pure.is_absolute()
        or ".." in pure.parts
        or pure.as_posix() != relative
    ):
        raise exc.precondition(
            f"Archive path {relative!r} is not a plain relative path inside the archive."
        )

    path = src.resolve() / relative

    try:
        resolved = path.resolve()

    except (OSError, RuntimeError) as error:
        raise exc.precondition(f"Archive path {relative!r} cannot be resolved.") from error

    if resolved != path:
        raise exc.precondition(
            f"Archive path {relative!r} passes through a link or leaves the archive."
        )

    if path.exists() and not path.is_file():
        raise exc.precondition(f"Archive path {relative!r} is not a regular file.")

    return path


# ....................... #


def verify_file(path: Path, expected_sha256: str) -> None:
    """Fail closed unless *path* exists and hashes to *expected_sha256*.

    The import side calls this before decoding a single row: a truncated download, a corrupted
    file, or a manifest that does not match its own payload must stop the import loudly, never
    surface as a handful of silently missing documents.
    """

    if not path.exists():
        raise exc.precondition(f"Archive file is missing: {path.name}")

    actual = file_sha256(path)

    if actual != expected_sha256:
        raise exc.precondition(
            f"Archive file {path.name} failed its checksum "
            f"(manifest {expected_sha256[:12]}…, file {actual[:12]}…) — the archive is corrupt "
            f"or was modified after it was written."
        )


# ....................... #


def read_rows(
    path: Path,
    *,
    compression: Compression = "gzip",
    cipher: ArchiveCipher | None = None,
    base_aad: str = "",
    max_line_bytes: int | None = None,
    path_label: str | None = None,
) -> AsyncGenerator[JsonDict]:
    """Yield each row of a compressed JSONL file, one decoded mapping at a time.

    An ``async`` generator so a plane's import reads the same shape it writes — a stream, one row
    of memory — and so the loop yields control between rows. The codec must match what the archive
    was written with (the manifest's ``compression``); when *cipher* is set the bytes are decrypted
    (verifying each ``FZEc`` frame) before decompression, with *base_aad* the file's archive path.
    When *max_line_bytes* is set, each decompressed line is bounded before it is decoded.
    """

    async def _gen() -> AsyncGenerator[JsonDict]:
        for row in _iter_rows(
            path,
            compression,
            cipher,
            base_aad,
            max_line_bytes=max_line_bytes,
            path_label=path_label,
        ):
            yield row

    return _gen()


def _iter_rows(
    path: Path,
    compression: Compression,
    cipher: ArchiveCipher | None,
    base_aad: str,
    *,
    max_line_bytes: int | None = None,
    path_label: str | None = None,
) -> Iterator[JsonDict]:
    for line in _iter_lines(
        path,
        compression,
        cipher,
        base_aad,
        max_line_bytes=max_line_bytes,
        path_label=path_label,
    ):
        if line.strip():
            yield orjson.loads(line)


def _iter_lines(
    path: Path,
    compression: Compression,
    cipher: ArchiveCipher | None,
    base_aad: str,
    *,
    max_line_bytes: int | None = None,
    path_label: str | None = None,
) -> Iterator[bytes]:
    with _open_source(path, cipher, base_aad) as source:
        if compression == "gzip":
            with gzip.GzipFile(fileobj=source, mode="rb") as handle:
                if max_line_bytes is None:
                    yield from handle
                else:
                    yield from _bounded_lines(handle, max_line_bytes, path_label)

        elif compression == "none":
            if max_line_bytes is None:
                yield from source
            else:
                yield from _bounded_lines(source, max_line_bytes, path_label)

        else:  # zstd
            reader = io.BufferedReader(_require_zstd().ZstdDecompressor().stream_reader(source))
            if max_line_bytes is None:
                yield from reader
            else:
                yield from _bounded_lines(reader, max_line_bytes, path_label)


def _bounded_lines(handle: Any, max_line_bytes: int, path_label: str | None) -> Iterator[bytes]:
    """Yield lines from a decompressed stream, refusing one longer than *max_line_bytes*.

    Reads bounded chunks and only accumulates up to the bound, so a small compressed row cannot
    force the whole decompressed line into memory before the refusal.
    """

    buf = bytearray()

    while True:
        chunk = handle.read(1 << 16)

        if not chunk:
            if buf:
                yield bytes(buf)
            return

        start = 0

        while start < len(chunk):
            end = chunk.find(b"\n", start)

            if end == -1:
                buf.extend(chunk[start:])
                if len(buf) > max_line_bytes:
                    raise archive_rejected(
                        f"decompressed row exceeds {max_line_bytes}-byte bound",
                        check="index",
                        path=path_label,
                    )
                break

            buf.extend(chunk[start : end + 1])
            if len(buf) > max_line_bytes:
                raise archive_rejected(
                    f"decompressed row exceeds {max_line_bytes}-byte bound",
                    check="index",
                    path=path_label,
                )
            yield bytes(buf)
            buf.clear()
            start = end + 1


def _open_source(path: Path, cipher: ArchiveCipher | None, base_aad: str) -> BinaryIO:
    """The byte source a decompressor reads: the raw file, or a decrypting reader over it."""

    if cipher is None:
        return path.open("rb")

    reader = cast("io.RawIOBase", _IteratorReader(cipher.open(path, base_aad=base_aad)))
    return io.BufferedReader(reader)


class _IteratorReader(io.RawIOBase):
    """A read-only file-like over an iterator of byte chunks — bridges the decrypt stream to a
    decompressor. Closing it closes the underlying generator (so the sealed file's handle closes),
    even if the decompressor stopped early."""

    def __init__(self, chunks: Iterator[bytes]) -> None:
        super().__init__()
        self._chunks = chunks
        self._buf = b""

    def readable(self) -> bool:
        return True

    def readinto(self, target: bytearray) -> int:  # type: ignore[override]
        while not self._buf:
            try:
                self._buf = next(self._chunks)
            except StopIteration:
                return 0

        take = min(len(target), len(self._buf))
        target[:take] = self._buf[:take]
        self._buf = self._buf[take:]
        return take

    def close(self) -> None:
        closer = getattr(self._chunks, "close", None)
        if closer is not None:
            closer()
        super().close()


# ....................... #


@attrs.define
class _BlobSink:
    """A content-addressed raw-blob file: written under a temp name, renamed to its own sha256.

    Sync (like :class:`JsonlWriter`) so its filesystem I/O stays out of the ``async`` body that
    drives it — the blob writer just feeds it chunks. Content-addressed: the final name is the hash
    of the bytes, so identical objects share one file (dedup) and a storage key — which may hold a
    ``/`` or a ``..`` — never dictates a path. Blobs are stored **raw** (already binary), no codec.
    """

    objects_dir: Path

    _digest: _Hasher = attrs.field(factory=hashlib.sha256, init=False)
    _digest384: _Hasher = attrs.field(factory=hashlib.sha384, init=False)
    size: int = attrs.field(default=0, init=False)
    _tmp: Path = attrs.field(
        init=False,
        default=attrs.Factory(
            lambda self: self.objects_dir / f".partial-{id(self):x}", takes_self=True
        ),
    )
    _handle: BinaryIO | None = attrs.field(default=None, init=False)

    def __enter__(self) -> _BlobSink:
        self.objects_dir.mkdir(parents=True, exist_ok=True)
        self._handle = self._tmp.open("wb")
        return self

    def write(self, chunk: bytes) -> int:
        if self._handle is None:  # pragma: no cover - misuse outside the context manager
            raise exc.internal("_BlobSink written to before entering its context")

        self._digest.update(chunk)
        self._digest384.update(chunk)
        self.size += len(chunk)
        return self._handle.write(chunk)

    def __exit__(self, *_: object) -> None:
        if self._handle is not None:
            self._handle.close()
            # Atomic publish; a re-run or a dedup just overwrites byte-identical content.
            self._tmp.replace(self.objects_dir / self.sha256)

    @property
    def sha256(self) -> str:
        return self._digest.hexdigest()

    @property
    def sha384(self) -> str:
        return "sha384:" + self._digest384.hexdigest()


# ....................... #


async def write_blob(
    chunks: AsyncIterator[bytes],
    objects_dir: Path,
    *,
    cipher: ArchiveCipher | None = None,
    base_aad: str = "",
) -> tuple[str, int]:
    """Stream a blob to ``objects_dir/<sha256>`` in bounded memory, returning ``(sha256, bytes)``.

    When *cipher* is set the object is sealed (``FZEc``) as it is written, so the file is ciphertext,
    the returned sha256 is over that ciphertext, and *base_aad* (the blob's identity) binds its
    frames. Encryption forgoes plaintext dedup — the random per-chunk nonces make two copies of one
    blob distinct files — which is the accepted cost of sealing.
    """

    with _BlobSink(objects_dir) as sink:
        if cipher is None:
            async for chunk in chunks:
                sink.write(chunk)
        else:
            sealing = cipher.sealing_sink(sink, base_aad=base_aad)
            async for chunk in chunks:
                sealing.write(chunk)
            # Seal the final frame into the sink before the context manager renames it into place.
            sealing.close()

    return sink.sha256, sink.size


async def write_blob_v3(
    chunks: AsyncIterator[bytes],
    objects_dir: Path,
    *,
    cipher: ArchiveCipher | None = None,
    base_aad: str = "",
) -> tuple[str, int, str]:
    """Like :func:`write_blob`, also returning the format-3 security digest of stored bytes."""

    with _BlobSink(objects_dir) as sink:
        if cipher is None:
            async for chunk in chunks:
                sink.write(chunk)
        else:
            sealing = cipher.sealing_sink(sink, base_aad=base_aad)
            async for chunk in chunks:
                sealing.write(chunk)
            sealing.close()

    return sink.sha256, sink.size, sink.sha384


# ....................... #


def read_blob(
    path: Path,
    *,
    expected_sha256: str,
    chunk_size: int,
    cipher: ArchiveCipher | None = None,
    base_aad: str = "",
) -> AsyncGenerator[bytes]:
    """Stream a stored blob back out in bounded chunks, after verifying its hash.

    A content file whose bytes do not match the sha256 the index recorded raises **before the
    stream is consumed for upload** — the object is hashed first (bounded memory), so a corrupt
    blob cannot be re-uploaded under a key that still looks intact. The checksum is over the file as
    stored (ciphertext when *cipher* is set); the plaintext's own integrity is the AEAD's.
    """

    verify_file(path, expected_sha256)

    async def _gen() -> AsyncGenerator[bytes]:
        source = (
            _iter_file_chunks(path, chunk_size)
            if cipher is None
            else cipher.open(path, base_aad=base_aad)
        )

        for chunk in source:
            yield chunk

    return _gen()


def _iter_file_chunks(path: Path, chunk_size: int) -> Iterator[bytes]:
    with path.open("rb") as handle:
        yield from iter(lambda: handle.read(chunk_size), b"")


# ----------------------- #
# Format-3 strict path and byte verification helpers


def archive_rejected(summary: str, *, check: str, path: str | None = None) -> Exception:
    """Build the format-3 refusal naming the failing check and path, never file contents."""

    where = f" (path {path!r})" if path is not None else ""

    details: dict[str, str] = {"check": check}
    if path is not None:
        details["path"] = path

    return exc.precondition(
        f"Archive rejected: {check}: {summary}{where}",
        code="archive_rejected",
        details=details,
    )


def validate_relative_path(relative: str, *, check: str = "path") -> PurePosixPath:
    """Validate a format-3 archive path: relative POSIX, UTF-8, no NUL/backslash/empty/dot segments."""

    if not isinstance(relative, str) or not relative:
        raise archive_rejected("path is empty or not a string", check=check, path=str(relative))

    try:
        relative.encode("utf-8")

    except UnicodeEncodeError as error:
        raise archive_rejected("path is not valid UTF-8", check=check, path=relative) from error

    if "\x00" in relative:
        raise archive_rejected("path contains a NUL byte", check=check, path=relative)

    if "\\" in relative:
        raise archive_rejected("path contains a backslash", check=check, path=relative)

    if relative.startswith("/"):
        raise archive_rejected("path is absolute", check=check, path=relative)

    parts = relative.split("/")

    if any(part in ("", ".", "..") for part in parts):
        raise archive_rejected(
            "path has an empty, '.' or '..' component", check=check, path=relative
        )

    return PurePosixPath(relative)


def strict_archive_file(
    src: Path, relative: str, *, check: str = "path"
) -> tuple[Path, os.stat_result]:
    """Resolve *relative* under *src* with ``lstat`` on every component, refusing links."""

    pure = validate_relative_path(relative, check=check)
    current = src
    last_stat: os.stat_result | None = None

    for index, part in enumerate(pure.parts):
        current = current / part

        try:
            info = os.lstat(current)

        except FileNotFoundError as error:
            raise archive_rejected("file is missing", check=check, path=relative) from error

        except OSError as error:
            raise archive_rejected(f"lstat failed: {error}", check=check, path=relative) from error

        if stat.S_ISLNK(info.st_mode):
            raise archive_rejected("path is a link", check=check, path=relative)

        is_last = index == len(pure.parts) - 1

        if not is_last and not stat.S_ISDIR(info.st_mode):
            raise archive_rejected("path component is not a directory", check=check, path=relative)

        if is_last and not stat.S_ISREG(info.st_mode):
            raise archive_rejected("path is not a regular file", check=check, path=relative)

        last_stat = info

    if last_stat is None:  # pragma: no cover - validate_relative_path rejects empty paths
        raise archive_rejected("path is empty", check=check, path=relative)

    return current, last_stat


def open_nofollow(path: Path) -> BinaryIO:
    """Open *path* read-only without following a final symlink."""

    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    return os.fdopen(os.open(path, flags), "rb")


def hash_file_sha384(path: Path) -> tuple[int, str]:
    """Return ``(size, "sha384:<hex>")`` of a file, read in bounded chunks."""

    digest = hashlib.sha384()
    size = 0

    with open_nofollow(path) as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
            size += len(chunk)

    return size, "sha384:" + digest.hexdigest()


def verify_strict_file(
    src: Path,
    relative: str,
    *,
    expected_size: int,
    expected_digest: str,
    check: str = "digest",
) -> None:
    """Verify a format-3 file's lstat size and SHA-384, refusing links along the path."""

    path, info = strict_archive_file(src, relative, check=check)

    if info.st_size != expected_size:
        raise archive_rejected(
            f"size mismatch (manifest {expected_size}, file {info.st_size})",
            check="size",
            path=relative,
        )

    actual_size, actual_digest = hash_file_sha384(path)

    if actual_digest != expected_digest:
        raise archive_rejected(
            f"digest mismatch (manifest {expected_digest[:19]}…, file {actual_digest[:19]}…)",
            check=check,
            path=relative,
        )

    if actual_size != expected_size:
        raise archive_rejected("size changed while hashing", check="size", path=relative)


def assert_archive_root(src: Path) -> os.stat_result:
    """The archive root must be a real directory, not writable by group or other."""

    try:
        info = os.lstat(src)

    except FileNotFoundError as error:
        raise archive_rejected("archive directory does not exist", check="bounds") from error

    if stat.S_ISLNK(info.st_mode):
        raise archive_rejected("archive root is a link", check="bounds", path=str(src))

    if not stat.S_ISDIR(info.st_mode):
        raise archive_rejected("archive root is not a directory", check="bounds", path=str(src))

    if info.st_mode & 0o022:
        raise archive_rejected(
            "archive root is writable by group or other", check="bounds", path=str(src)
        )

    return info


def walk_archive_files(src: Path) -> list[Path]:
    """Every regular file under *src*; any link or special file anywhere is refused."""

    found: list[Path] = []
    stack = [src]

    while stack:
        directory = stack.pop()

        try:
            entries = list(os.scandir(directory))

        except OSError as error:
            raise archive_rejected(f"cannot list archive: {error}", check="path") from error

        for entry in entries:
            path = Path(entry.path)
            info = os.lstat(path)
            name = path.relative_to(src).as_posix()

            if stat.S_ISLNK(info.st_mode):
                raise archive_rejected("archive path is a link", check="path", path=name)

            if stat.S_ISDIR(info.st_mode):
                stack.append(path)

            elif stat.S_ISREG(info.st_mode):
                found.append(path)

            else:
                raise archive_rejected(
                    "archive path is not a regular file", check="path", path=name
                )

    return found
