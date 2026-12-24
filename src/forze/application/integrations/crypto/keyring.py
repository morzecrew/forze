"""Keyring — the tenant-aware, caching bridge between async KMS and value crypto.

The keyring is the process-wide service that integration adapters call to encrypt
and decrypt byte values. It:

- resolves the tenant's key-encryption key via a :class:`KeyDirectoryPort`
  (single-key or per-tenant / BYOK),
- performs envelope encryption with a :class:`~forze.base.crypto.Aead`, and
- caches data keys so a key-encryption-key round-trip is amortized: an active
  data key is reused for many values on the encrypt path, and unwrapped data keys are
  cached on the decrypt path, each within the keyring's
  :class:`~forze.application.contracts.crypto.DataKeyBudget`.

Caching is also what lets a *synchronous* codec encrypt/decrypt: an async
pre-pass (:meth:`Keyring.warm` before a sync encode, :meth:`Keyring.ensure_unwrapped`
before a sync decode) primes the cache, then :meth:`Keyring.encrypt_sync` /
:meth:`Keyring.decrypt_sync` run purely against it — raising ``cipher_not_warm``
on a cold miss rather than blocking. On the async seams (object storage) the
cache is a pure latency optimization: a cold value simply pays one KMS call inline.

Every call names a scope. A tenant is its own scope; ``tenant=None`` is the
deployment's scope, authorized against the key the directory resolves for no tenant
and its previous key, never a skipped check. A cached data key answers only to what it
was resolved under: the encrypt cache is keyed by key id, key version and suite, the
decrypt cache by scope, key id, key version, suite and wrapped key, so a hit carries
the authorization of the call that filled it. :meth:`Keyring.decrypt_unscoped` is the
one way to open a value with no scope, and it is counted.
"""

import asyncio
import inspect
import math
import os
import sys
import weakref
import zlib
from collections import OrderedDict
from collections.abc import AsyncIterator, Iterable
from datetime import timedelta
from typing import TYPE_CHECKING, Any, Final, final

import attrs

from forze.application.contracts.crypto import (
    CryptoEvidence,
    CryptoKeyringStats,
    CryptoPolicy,
    DataKeyBudget,
    KeyDirectoryPort,
    KeyDirectoryWithPrevious,
    KeyManagementPort,
    KeyRef,
    LockableKeyManagementPort,
    SecurityFloorState,
    SyncKeyDirectoryPort,
    SyncKeyDirectoryWithPrevious,
    SyncKeyManagementPort,
    key_backend_evidence,
)
from forze.application.contracts.crypto.assurance import CryptoOperation
from forze.application.contracts.crypto.cipher import (
    SuiteDispatch,
    aead_storage_evidence,
    key_namespace_for,
)
from forze.application.contracts.crypto.value_objects import _expiring_at_once
from forze.application.contracts.tenancy import TenantIdentity
from forze.base.crypto import (
    DEFAULT_CHUNK_SIZE,
    DEFAULT_MAX_CHUNK_SIZE,
    MAX_CHUNK_SIZE,
    PROVIDER_DEFAULT,
    Aead,
    ChunkedHeader,
    ChunkedHeaderV2,
    ChunkedStreamReader,
    ChunkedStreamReaderV2,
    EncryptedEnvelope,
    KeyedAead,
    ParsedEnvelope,
    bind_aead,
    chunk_frame_aad,
    chunk_frame_nonce,
    fresh_nonce,
    open_chunk,
    open_chunk_v2,
    pack_chunked_header,
    pack_chunked_header_v2,
    pack_envelope,
    pack_whole_header,
    parse_chunked_header_v2,
    parse_envelope,
    parse_frame,
    parse_frame_v2,
    seal_chunk,
    unpack_chunked_header,
    v1_suite,
    whole_aad,
)
from forze.base.exceptions import exc
from forze.base.primitives import current_time_source

if TYPE_CHECKING:
    from forze.application.execution import WiringFinding

# ----------------------- #

_LOCK_STRIPES = 64
"""Fixed number of fill-lock stripes (bounds the lock set regardless of key count)."""

_UNSCOPED = "\x00unscoped"
"""Decrypt-cache scope of :meth:`Keyring.decrypt_unscoped`. No tenant id renders as it, so
an unscoped fill never serves a scoped call, nor the reverse."""

_EncKey = tuple[str, str | None, str]
"""Encrypt-cache key: ``(key_id, key_version, suite)``, id and version as the directory
named them."""

_DecKey = tuple[str | None, str, str | None, str, bytes]
"""Decrypt-cache key: ``(scope, key_id, key_version, suite, wrapped_dek)``; scope ``None``
is the deployment's."""

# ....................... #


def _scope(tenant: TenantIdentity | None) -> str | None:
    """The cache scope of a call: the tenant id, or ``None`` for the deployment."""

    return None if tenant is None else str(tenant.tenant_id)


def _as_parsed(envelope: ParsedEnvelope | EncryptedEnvelope) -> ParsedEnvelope:
    """A v1 :class:`EncryptedEnvelope` as a parsed envelope, or *envelope* when already parsed."""

    if isinstance(envelope, ParsedEnvelope):
        return envelope

    return ParsedEnvelope(
        suite=v1_suite(envelope.alg, chunked=False).id,
        key_namespace=None,
        key_id=envelope.key_id,
        key_version=envelope.key_version,
        wrap=PROVIDER_DEFAULT,
        wrapped_dek=envelope.wrapped_dek,
        nonce=envelope.nonce,
        associated_prefix=b"",
        ciphertext=envelope.ciphertext,
    )


def _dec_key(scope: str | None, envelope: ParsedEnvelope | EncryptedEnvelope) -> _DecKey:
    parsed = _as_parsed(envelope)
    return (scope, parsed.key_id, parsed.key_version, parsed.suite, parsed.wrapped_dek)


def _not_warm(operation: str) -> Exception:
    return exc.internal(
        f"Keyring not warmed for {operation}: run the async pre-pass "
        f"(warm()/ensure_unwrapped()) before the synchronous codec {operation}.",
        code="core.crypto.cipher_not_warm",
    )


def _unauthorized() -> Exception:
    return exc.validation(
        "Envelope key id does not belong to the call's scope (its tenant, or the "
        "deployment when no tenant is given); refusing to unwrap under a key the caller "
        "does not own.",
        code="core.crypto.key_id_unauthorized",
    )


def _revoked() -> Exception:
    return exc.unavailable(
        "The keyring was revoked while this operation held a data key; retry it.",
        code="core.crypto.key_revoked",
    )


def _over_budget(size: int, limit: int) -> Exception:
    return exc.validation(
        f"A value of {size} bytes is longer than the {limit} bytes one data key may seal "
        "(DataKeyBudget.encrypt_max_bytes); raise the bound above the largest value, or "
        "stream it.",
        code="core.crypto.value_over_budget",
    )


def _stream_over_budget(limit: int) -> Exception:
    return exc.validation(
        f"The stream reached more chunks than the {limit} one data key may seal "
        "(DataKeyBudget.stream_max_chunks); raise the bound or the chunk size.",
        code="core.crypto.value_over_budget",
    )


def _budget_and_alias() -> Exception:
    return exc.configuration(
        "Keyring takes a budget or its aliases (max_dek_messages, dek_ttl_seconds), "
        "not both: set the values on the DataKeyBudget",
        code="core.crypto.budget_and_alias",
    )


def _purged() -> Exception:
    return exc.unavailable(
        "The keyring's cache lost this pre-pass's keys again (a purge, a revoke or a TTL) "
        "while it ran a second time; retry it.",
        code="core.crypto.cache_purged",
    )


def _fresh_locks() -> tuple[asyncio.Lock, ...]:
    return tuple(asyncio.Lock() for _ in range(_LOCK_STRIPES))


_ALIAS_TTL_CEILING: Final = timedelta.max.total_seconds()
"""Seconds past which ``dek_ttl_seconds`` never expired a key: no deadline was reached."""

_ALIAS_UNBOUNDED_USES: Final = sys.maxsize
"""The use bound ``max_dek_messages`` at or past this, infinity included, maps to: no key's
count reaches it."""


def _alias_uses(max_dek_messages: float | None) -> int:
    """The use bound ``max_dek_messages`` enforced, for any number it took.

    A key sealed again while ``uses < max_dek_messages``, which for a whole count of uses is
    ``uses < ceil(max_dek_messages)``. NaN never compared true, so each key sealed once.
    """

    if max_dek_messages is None:
        return DataKeyBudget().encrypt_max_uses

    if max_dek_messages != max_dek_messages or max_dek_messages < 1:  # NaN, or none left
        return 1

    if max_dek_messages >= _ALIAS_UNBOUNDED_USES:
        return _ALIAS_UNBOUNDED_USES

    return math.ceil(max_dek_messages)


def _alias_budget(max_dek_messages: float | None, dek_ttl_seconds: float | None) -> DataKeyBudget:
    """The budget ``max_dek_messages`` and ``dek_ttl_seconds`` describe, for any value they took.

    The aliases refuse nothing they accepted before the budget existed. A use bound under one
    already sealed each value under a fresh key, as one does, and any other number becomes the
    whole bound it enforced (:func:`_alias_uses`). A TTL at or under zero expires a
    key the moment it is cached, as it always did. A positive TTL under one microsecond, the
    shortest a ``timedelta`` holds, becomes one microsecond. A TTL that is not a number, or too
    long for a ``timedelta``, never expired a key.
    """

    uses = _alias_uses(max_dek_messages)

    if dek_ttl_seconds is not None and dek_ttl_seconds <= 0:
        return _expiring_at_once(uses)

    ttl: timedelta | None = None

    if dek_ttl_seconds is not None and dek_ttl_seconds < _ALIAS_TTL_CEILING:
        ttl = max(timedelta(seconds=dek_ttl_seconds), timedelta.resolution)

    return DataKeyBudget(encrypt_max_uses=uses, encrypt_ttl=ttl, decrypt_ttl=ttl)


# ....................... #


@final
@attrs.define(slots=True, frozen=True)
class _FrozenFieldCipher:
    """Thread-safe, decrypt-only snapshot of a :class:`Keyring`'s field-cipher path.

    Built by :meth:`Keyring.freeze_decryptor` from pre-resolved data keys, so
    :meth:`decrypt_sync` does pure AEAD against a plain dict — no shared, LRU-mutating cache —
    and is safe to call off the event loop (e.g. under ``run_cpu_map``). A
    :class:`~forze.application.contracts.crypto.FieldCipherPort` structurally: ``warm`` /
    ``ensure_unwrapped`` are no-ops (already resolved) and encrypt is unsupported.

    It holds the data keys of one scope, the one it was frozen under, and stops with
    ``core.crypto.key_revoked`` once its keyring is revoked."""

    ciphers: dict[_DecKey, KeyedAead] = attrs.field(repr=False)
    """Resolved data keys for this batch, by decrypt-cache key (scope included), each bound
    into its cipher (``repr`` suppressed — the values hold plaintext data keys). The ciphers
    are shared with the source keyring's cache entries; they keep no per-call state."""

    ring: "Keyring" = attrs.field(repr=False)
    """The keyring it was frozen from; only its revocation fence and its suite dispatch, which
    nothing changes, are read."""

    fence: int
    """The keyring's revocation fence when the snapshot was taken."""

    # ....................... #

    async def warm(self, tenant: TenantIdentity | None) -> None:
        return None

    # ....................... #

    async def ensure_unwrapped(
        self,
        envelopes: Iterable[ParsedEnvelope | EncryptedEnvelope],
        *,
        tenant: TenantIdentity | None = None,
    ) -> None:
        return None

    # ....................... #

    def encrypt_sync(
        self,
        plaintext: bytes,
        *,
        tenant: TenantIdentity | None,
        aad: bytes = b"",
    ) -> bytes:
        raise exc.internal("frozen field cipher is decrypt-only")

    # ....................... #

    def decrypt_sync(
        self,
        blob: bytes,
        *,
        aad: bytes = b"",
        tenant: TenantIdentity | None = None,
    ) -> bytes:
        return self.decrypt_envelope_sync(parse_envelope(blob), aad=aad, tenant=tenant)

    # ....................... #

    def decrypt_envelope_sync(
        self,
        envelope: ParsedEnvelope | EncryptedEnvelope,
        *,
        aad: bytes = b"",
        tenant: TenantIdentity | None = None,
    ) -> bytes:
        """Open *envelope* with a data key frozen under *tenant*'s scope (the deployment's
        when ``None``); a key frozen under another scope is a miss (``cipher_not_warm``)."""

        parsed = _as_parsed(envelope)
        self.ring._suites.aead_for(parsed.suite, chunked=False)

        if self.ring._floor is not None:  # the per-field path: no call without a floor
            # Maybe in a worker thread: judge the floor as held, revoking nothing from here.
            self.ring._admit("read", parsed.suite, chunked=False, expire=False)

        self.ring._check_fence(self.fence)
        cipher = self.ciphers.get(_dec_key(_scope(tenant), parsed))

        if cipher is None:
            raise _not_warm("decrypt")

        open_aad = whole_aad(parsed.associated_prefix, aad) if parsed.associated_prefix else aad
        return cipher.open(nonce=parsed.nonce, ciphertext=parsed.ciphertext, aad=open_aad)


# ....................... #


def _lru_get(cache: OrderedDict[Any, Any], key: Any) -> Any:
    value = cache.get(key)

    if value is not None:
        cache.move_to_end(key)

    return value


# ....................... #


def _lru_put(cache: OrderedDict[Any, Any], key: Any, value: Any, *, cap: int) -> None:
    cache[key] = value
    cache.move_to_end(key)

    while len(cache) > cap:
        cache.popitem(last=False)


# ....................... #


async def _rechunk(
    source: AsyncIterator[bytes],
    chunk_size: int,
) -> AsyncIterator[tuple[bytes, bool]]:
    """Re-chunk *source*'s arbitrary byte runs into ``(chunk, is_final)`` of *chunk_size*.

    Holds one chunk of lookahead so exactly one chunk is flagged final — even when the
    input is empty (one empty final chunk) or an exact multiple of *chunk_size* (no
    spurious trailing empty chunk).
    """

    buffer = bytearray()
    pending: bytes | None = None

    async for piece in source:
        buffer.extend(piece)

        while len(buffer) >= chunk_size:
            full = bytes(buffer[:chunk_size])
            del buffer[:chunk_size]

            if pending is not None:
                yield pending, False

            pending = full

    if pending is None:
        yield bytes(buffer), True  # whole (possibly empty) input fit in one chunk
        return

    if buffer:
        yield pending, False
        yield bytes(buffer), True

    else:
        yield pending, True  # the last full chunk terminates the stream


# ....................... #


@final
@attrs.define(slots=True)
class _ActiveDataKey:
    """A cached data key used for encryption, with a reuse counter."""

    cipher: KeyedAead = attrs.field(repr=False)
    """The raw data-encryption key bound into its AEAD (built once, reused per seal) —
    ``repr`` suppressed so no log/trace/debugger dump of the keyring or its caches can
    print the key (mirrors ``DataKey.plaintext``)."""

    wrapped: bytes = attrs.field(repr=False)
    """Wrapped data-encryption key — ``repr`` suppressed (mirrors ``DataKey.wrapped``)."""

    key_id: str
    """ID of the data key."""

    key_version: str | None
    """Version of the data key."""

    suite: str = ""
    """The suite this active key seals under."""

    uses: int = 0
    """Number of times the data key has been used."""

    sealed: int = 0
    """Plaintext bytes sealed under the data key, reserved by each seal as it takes the key."""

    expires_at: float | None = None
    """Monotonic deadline after which this cached key is stale and must be regenerated
    (``None`` = no TTL). Bounds how long a rotated/revoked KEK's data key stays live."""

    opens_until: float | None = None
    """Monotonic deadline past which no decrypt-cache copy its seals leave for reading their
    own writes back may live: the longer of the two TTLs counted from the fill, the last time
    the key backend was asked (``None`` when either path has no TTL)."""

    spare: "_ActiveDataKey | None" = attrs.field(default=None, repr=False)
    """A fresh key a warm generated once a value within the byte bound might no longer fit
    this one, for the synchronous seal it does not fit to take in its place."""


# ....................... #


@final
@attrs.define(slots=True)
class _CachedDek:
    """An unwrapped data key on the decrypt path, with an optional staleness deadline."""

    cipher: KeyedAead = attrs.field(repr=False)
    """The raw data-encryption key bound into its AEAD — built once per cached key, so
    it lives and is evicted exactly with the entry; ``repr`` suppressed (mirrors
    ``DataKey.plaintext``)."""

    expires_at: float | None = None
    """Monotonic deadline after which the entry is treated as a miss and re-unwrapped."""


# ....................... #


@final
@attrs.define(slots=True, frozen=True)
class _ResolvedKey:
    """A scope's key reference as the directory last resolved it, with the decrypt-side TTL."""

    key_ref: KeyRef
    """The scope's current key-encryption key."""

    expires_at: float | None = None
    """Monotonic deadline after which the directory is read again."""

    started: int = 0
    """The number the lookup that read this answer took when it started."""


# ....................... #


@final
@attrs.define(slots=True, frozen=True)
class _ChunkedStreamOpener:
    """Random-access opener over one chunked object with its data key resolved.

    Built by :meth:`Keyring.open_chunked_stream`; opens an individual frame at its index
    against the pre-unwrapped data key, so a ranged reader can decrypt only the chunks a
    byte range covers. Stops with ``core.crypto.key_revoked`` once its keyring is revoked.
    """

    aead: Aead
    """The AEAD of the suite the stream's header names."""

    _dek: bytes = attrs.field(repr=False, alias="dek")
    """Pre-unwrapped data key."""

    _aad: bytes = attrs.field(repr=False, alias="aad")
    """Additional authenticated data."""

    chunk_size: int
    """Size of each chunk."""

    header_len: int
    """Length of the header."""

    _ring: "Keyring" = attrs.field(repr=False, alias="ring")
    """The keyring that opened the stream; its revocation fence and its floor's grant expiry
    are read."""

    _fence: int = attrs.field(alias="fence")
    """The keyring's revocation fence when the stream was opened."""

    suite: str = ""
    """The catalogued suite the header names."""

    is_v2: bool = False
    """Whether the stream is the authenticated-header v2 format."""

    tag_size: int = 16
    """The AEAD tag length of the suite."""

    _v2_header: ChunkedHeaderV2 | None = attrs.field(default=None, repr=False)
    """The parsed v2 header, for a v2 stream."""

    # ....................... #

    @property
    def v2_header(self) -> ChunkedHeaderV2 | None:
        """The parsed v2 header, or ``None`` for a v1 stream."""

        return self._v2_header

    @property
    def frame_stride(self) -> int | None:
        """A v1 stream's computed stride is unknown until a frame is parsed; a v2 stream's
        non-final frame is fixed: ``1 + chunk_size + tag``."""

        return 1 + self.chunk_size + self.tag_size if self.is_v2 else None

    # ....................... #

    def parse_frame(self, data: bytes | bytearray, offset: int = 0) -> tuple[Any, int]:
        """Parse one frame from *data* at *offset* in this stream's format."""

        if self.is_v2:
            if self._v2_header is None:
                raise exc.internal("v2 chunked opener has no parsed header")

            return parse_frame_v2(data, offset, header=self._v2_header)

        return parse_frame(bytes(data), offset)

    # ....................... #

    def open_frame(self, index: int, frame: Any) -> bytes:
        """Open the frame at *index*; on the event loop, where a grant's end may revoke."""

        self._ring._check_chunk(self._fence)

        if self.is_v2:
            if self._v2_header is None:
                raise exc.internal("v2 chunked opener has no parsed header")

            return open_chunk_v2(
                self.aead,
                key=self._dek,
                header=self._v2_header,
                caller_aad=self._aad,
                index=index,
                frame=frame,
            )

        return open_chunk(
            self.aead,
            key=self._dek,
            base_aad=self._aad,
            index=index,
            frame=frame,
        )


@final
@attrs.define(slots=True, kw_only=True, eq=False)  # identity: weakly held by the fork hook
class Keyring:
    """Tenant-aware envelope cipher with data-key caching (a :class:`BytesCipherPort`)."""

    kms: KeyManagementPort
    """Backend that generates and unwraps data keys."""

    _aead: Aead = attrs.field(alias="aead")
    """Local authenticated cipher applied under each data key (see :attr:`aead`)."""

    directory: KeyDirectoryPort
    """Resolves a tenant to its key-encryption-key reference."""

    _budget_given: DataKeyBudget | None = attrs.field(default=None, alias="budget")
    """How far one data key may be used, sealing and opening apart (see :attr:`budget`).
    ``None`` takes the defaults, or what the aliases ``max_dek_messages`` and
    ``dek_ttl_seconds`` describe; giving a budget and an alias together refuses."""

    _max_dek_messages: int | None = attrs.field(default=None, alias="max_dek_messages")
    """Alias: sets :attr:`DataKeyBudget.encrypt_max_uses`."""

    decrypt_cache_max: int = 1024
    """Maximum unwrapped data keys to keep on the decrypt path (LRU)."""

    enc_cache_max: int = 1024
    """Maximum active data keys / tenant→key entries to keep (LRU). Bounds memory
    in deployments with many distinct tenants/keys; eviction just re-fetches."""

    _dek_ttl_seconds: float | None = attrs.field(default=None, alias="dek_ttl_seconds")
    """Alias: sets both :attr:`DataKeyBudget.encrypt_ttl` and
    :attr:`DataKeyBudget.decrypt_ttl`, in seconds."""

    max_chunk_size: int = DEFAULT_MAX_CHUNK_SIZE
    """The largest chunk size a chunked stream may declare to be read (64 MiB by default):
    a reader holds up to one chunk per frame. :meth:`encrypt_stream` writes at most the
    default whatever this is set to. Raise it only to read objects written with a larger
    chunk."""

    _policy: CryptoPolicy | None = attrs.field(default=None, alias="policy")
    """The deployment's crypto policy (see :attr:`policy`)."""

    min_reader_generation: int = 1
    """The lowest reader generation every reader of this deployment's data runs; an issue
    suite needing a higher generation is refused at wiring."""

    key_namespace: str | None = None
    """The provider namespace written into a v2 header's ``key_ns``, or a value derived from
    the key backend's evidence when omitted."""

    _floor: SecurityFloorState | None = attrs.field(default=None, alias="floor")
    """The security floor the process holds, asked before each seal and open: a withdrawn
    suite fails closed, a policy below the floor refuses everything, and each raise or new
    withdrawal the floor observes revokes this keyring. ``CryptoDepsModule(floor_record=True)``
    passes it."""

    # ....................... #

    _suites: SuiteDispatch = attrs.field(init=False, repr=False)
    """Which AEAD opens each suite this keyring may read, compiled from :attr:`aead`,
    :attr:`policy` and :attr:`min_reader_generation` when it is built."""

    _key_namespace: str = attrs.field(init=False, repr=False)
    """The provider namespace written into v2 headers."""

    _budget: DataKeyBudget = attrs.field(init=False)
    """The budget in force: the one given, or the one its aliases describe."""

    _enc_cache: OrderedDict[_EncKey, _ActiveDataKey] = attrs.field(
        factory=OrderedDict,
        init=False,
        repr=False,
    )
    """(key id, key version, suite) → active data key (encrypt path, LRU). ``repr``
    suppressed — holds plaintext data keys."""

    _dec_cache: OrderedDict[_DecKey, _CachedDek] = attrs.field(
        factory=OrderedDict,
        init=False,
        repr=False,
    )
    """(scope, key id, key version, suite, wrapped data key) → cached plaintext data key,
    bound into its cipher (decrypt path, LRU). ``repr`` suppressed — the entries hold
    plaintext data keys."""

    _tenant_key: OrderedDict[str | None, _ResolvedKey] = attrs.field(
        factory=OrderedDict, init=False
    )
    """scope → its resolved key reference (lets the sync path skip the directory, LRU)."""

    _locks: tuple[asyncio.Lock, ...] = attrs.field(
        factory=_fresh_locks,
        init=False,
        repr=False,
    )
    """Fixed stripe of fill locks, indexed by key_id hash. A cold key still triggers a
    single KMS call while different keys (e.g. tenants) fill in parallel; the stripe
    bounds the lock set so it can't grow unbounded with rotating/per-tenant key_ids.
    Two key_ids that collide on a stripe just serialize their fills (harmless)."""

    _generation: int = attrs.field(default=0, init=False)
    """Bumped by :meth:`purge` and :meth:`revoke`: a fill publishes only in the generation
    it started in."""

    _fence: int = attrs.field(default=0, init=False)
    """Bumped by :meth:`revoke` only: streams, openers and snapshots check it per frame or
    open."""

    _lookups: int = attrs.field(default=0, init=False)
    """Numbers each directory lookup as it starts, so a slow answer that read the directory
    first never replaces one that read it later."""

    _forgotten: int = attrs.field(default=0, init=False)
    """The latest start among answers dropped by eviction or expiry. A scope with no answer
    remembers only a lookup that started after it, since a dropped answer may have been newer
    than the one arriving. A purge needs no mark: it drops every lookup still out."""

    # Cumulative observability counters (sampled by ``instrument_crypto``). Plain ints:
    # increments happen on the event loop thread / sync codec path, never concurrently.
    _n_generated: int = attrs.field(default=0, init=False)
    _n_unwrapped: int = attrs.field(default=0, init=False)
    _n_enc_hits: int = attrs.field(default=0, init=False)
    _n_dec_hits: int = attrs.field(default=0, init=False)
    _n_cold: int = attrs.field(default=0, init=False)
    _n_budget_rotations: int = attrs.field(default=0, init=False)
    _n_fenced: int = attrs.field(default=0, init=False)
    _n_unscoped: int = attrs.field(default=0, init=False)
    _n_revocations: int = attrs.field(default=0, init=False)

    # ....................... #

    @property
    def aead(self) -> Aead:
        """Local authenticated cipher applied under each data key. Read-only: the keyring's
        suite dispatch is compiled from it when the keyring is built."""

        return self._aead

    @property
    def policy(self) -> CryptoPolicy | None:
        """The deployment's crypto policy, whose read set decides which other framework suites
        this keyring opens: each value is opened with the AEAD of the suite its header names,
        and a suite outside the set is refused before any key lookup. The suites of :attr:`aead`
        always open, and with ``None`` they are the only ones, as before. Writes always seal
        under :attr:`aead`. ``CryptoDepsModule`` passes its ``required_crypto``. Read-only, like
        :attr:`aead`."""

        return self._policy

    # ....................... #

    def __attrs_post_init__(self) -> None:
        if self._budget_given is None:
            self._budget = _alias_budget(self._max_dek_messages, self._dek_ttl_seconds)

        elif self._max_dek_messages is not None or self._dek_ttl_seconds is not None:
            raise _budget_and_alias()

        else:
            self._budget = self._budget_given

        if not 1 <= self.max_chunk_size <= MAX_CHUNK_SIZE:
            raise exc.configuration(
                f"Keyring max_chunk_size must be in [1, {MAX_CHUNK_SIZE}], "
                f"got {self.max_chunk_size}",
                code="core.crypto.chunked_bad_chunk_size",
            )

        self._suites = SuiteDispatch(
            self._aead,
            self._policy,
            self.min_reader_generation,
        )
        self._key_namespace = (
            self.key_namespace if self.key_namespace is not None else key_namespace_for(self.kms)
        )

        if self._floor is not None:
            self._floor.attach(self)

        # A backend that can lock tells this keyring when it does, so no data key cached
        # here outlives the master keys it was unwrapped with.
        if isinstance(self.kms, LockableKeyManagementPort):
            self.kms.on_lock(self.purge)

        _LIVE.add(self)

    # ....................... #

    @property
    def budget(self) -> DataKeyBudget:
        """How far one data key may be used, sealing and opening apart.

        Encrypt reuse is bounded by uses and by :attr:`DataKeyBudget.encrypt_ttl`; an
        unwrapped key and a scope's resolved key reference live for
        :attr:`DataKeyBudget.decrypt_ttl`. Warming spends nothing, and opens are not counted.
        """

        return self._budget

    # ....................... #

    @property
    def max_dek_messages(self) -> int:
        """Seals per active data key: :attr:`DataKeyBudget.encrypt_max_uses`. Setting it
        rebuilds the budget the aliases describe, and refuses on a keyring given a budget."""

        return self._budget.encrypt_max_uses

    @max_dek_messages.setter
    def max_dek_messages(self, value: int) -> None:
        self._set_aliases(value, self._dek_ttl_seconds)

    # ....................... #

    @property
    def dek_ttl_seconds(self) -> float | None:
        """The longest a cached data key stays live, in seconds: the longer of the budget's two
        TTLs, or ``None`` when either path has none. Setting it sets both TTLs, as
        :attr:`max_dek_messages` sets the use bound."""

        longest = self._longest_ttl()

        return None if longest is None else longest.total_seconds()

    @dek_ttl_seconds.setter
    def dek_ttl_seconds(self, value: float | None) -> None:
        self._set_aliases(self._max_dek_messages, value)

    # ....................... #

    def _set_aliases(self, max_dek_messages: int | None, dek_ttl_seconds: float | None) -> None:
        if self._budget_given is not None:
            raise _budget_and_alias()

        self._max_dek_messages, self._dek_ttl_seconds = max_dek_messages, dek_ttl_seconds
        self._budget = _alias_budget(max_dek_messages, dek_ttl_seconds)

    # ....................... #

    def _longest_ttl(self) -> timedelta | None:
        """The longer of the budget's two TTLs, or ``None`` when either path has none: how long
        a data key may stay cached on either path after the key backend was last asked."""

        encrypt_ttl, decrypt_ttl = self._budget.encrypt_ttl, self._budget.decrypt_ttl

        if encrypt_ttl is None or decrypt_ttl is None:
            return None

        return max(encrypt_ttl, decrypt_ttl)

    # ....................... #

    def posture_findings(self) -> tuple["WiringFinding", ...]:
        """The key backend's own posture findings, so a production posture judges the backend
        however this keyring is wired, built ``Deps`` included."""

        report = getattr(self.kms, "posture_findings", None)

        return tuple(report()) if inspect.ismethod(report) else ()

    # ....................... #

    def crypto_evidence(self) -> tuple[CryptoEvidence, ...]:
        """Records for each format, ``crypto.keyring/fzev1`` and ``crypto.keyring/fzec1`` (see
        :func:`~forze.application.contracts.crypto.cipher.aead_storage_evidence`), then the key
        backend's own, so the backend is judged however this keyring is wired. Read from
        configuration only."""

        backend = key_backend_evidence(self.kms)
        whole = self._suites.issue_whole
        chunked = self._suites.issue_chunked

        if chunked is None:
            raise exc.internal("keyring has no chunked issue suite")

        whole_opener = self._suites.opener_for_issue(whole)
        chunked_opener = self._suites.opener_for_issue(chunked)

        return (
            *aead_storage_evidence(
                f"crypto.keyring/{whole.encoding}",
                whole_opener,
                backend,
                chunked=False,
                suite=whole.id,
            ),
            *aead_storage_evidence(
                f"crypto.keyring/{chunked.encoding}",
                chunked_opener,
                backend,
                chunked=True,
                suite=chunked.id,
            ),
            *backend,
        )

    # ....................... #

    def purge(self) -> None:
        """Drop every cached data key, on the encrypt and the decrypt path alike.

        For a backend whose key material just went away (a lock, a revocation): until the
        next fill, every value is sealed or opened through the KMS again, which refuses if
        it can no longer unwrap. Also forgets the tenant-to-key resolutions, which hold no
        secret but are re-read the same way. Called by a lockable backend on each lock
        (:class:`~forze.application.contracts.crypto.LockableKeyManagementPort`).

        It cannot reach what an operation already in flight holds: a stream being sealed
        or opened, or a decrypt snapshot taken for one batch, finishes with its key. A
        fill whose KMS call was out when this ran serves the call that asked for it and is
        not cached. To stop in-flight work too, call :meth:`revoke`.
        """

        self._enc_cache.clear()
        self._dec_cache.clear()
        self._tenant_key.clear()
        self._generation += 1

    # ....................... #

    def revoke(self) -> None:
        """Drop every cached data key, as :meth:`purge` does, and stop in-flight work.

        The emergency path. A stream being sealed or opened, a random-access opener and a
        decrypt snapshot raise ``core.crypto.key_revoked`` (kind ``unavailable``) at their
        next frame or open. A fill whose KMS call was out when this ran is dropped and
        resolved once more against the KMS as it now is, whether it answered or failed.
        Plaintext a stream already yielded was authenticated chunk by chunk.

        This process only: other processes keep their caches until their TTLs run out or
        their own revocation. It drops references; it does not erase memory. Register it
        with ``kms.on_lock(keyring.revoke)`` to have a lock stop in-flight work too.
        """

        self.purge()
        self._fence += 1
        self._n_revocations += 1

    # ....................... #

    def _admit(
        self, operation: CryptoOperation, suite: str, *, chunked: bool = False, expire: bool = True
    ) -> None:
        """Ask the security floor, when one is wired and it can refuse anything; *expire*
        as :meth:`SecurityFloorState.admit` takes it."""

        floor = self._floor

        if floor is not None and floor.restricting:
            floor.admit(operation, suite, expire=expire)

    # ....................... #

    def _check_chunk(self, fence: int) -> None:
        """:meth:`_check_fence` before a stream's next chunk, on the event loop: a recovery
        grant that ended since the stream began is dropped first, revoking as a raise does."""

        self._drop_expired()
        self._check_fence(fence)

    # ....................... #

    def _drop_expired(self) -> None:
        """:meth:`SecurityFloorState.drop_expired` when a floor is wired and can refuse, on
        the event loop: a grant that already ended is dropped before a fence is captured or
        checked, and its revoke, if any, is not mistaken for a revoke during the new work."""

        floor = self._floor

        if floor is not None and floor.restricting:
            floor.drop_expired()

    # ....................... #

    def _check_fence(self, fence: int) -> None:
        """Raise ``core.crypto.key_revoked`` if :meth:`revoke` ran since *fence* was read."""

        if self._fence != fence:
            raise _revoked()

    # ....................... #

    def _after_fork(self) -> None:
        # A stripe held across a KMS await in the parent stays held here, where no task
        # exists to release it; and a child must never seal under its parent's data key
        # with a second, independent use counter.
        self._locks = _fresh_locks()
        self.revoke()

    # ....................... #

    def stats(self) -> CryptoKeyringStats:
        """Snapshot the keyring's cumulative KMS + cache counters for metrics export."""

        return CryptoKeyringStats(
            data_keys_generated=self._n_generated,
            data_keys_unwrapped=self._n_unwrapped,
            encrypt_cache_hits=self._n_enc_hits,
            decrypt_cache_hits=self._n_dec_hits,
            cold_misses=self._n_cold,
            budget_rotations=self._n_budget_rotations,
            fenced_fills=self._n_fenced,
            unscoped_decrypts=self._n_unscoped,
            revocations=self._n_revocations,
        )

    # ....................... #

    def _lock_for(self, key_id: str) -> asyncio.Lock:
        # Deterministic key_id → stripe mapping via a stable hash (CRC32, like the
        # L1 cache), NOT Python's ``hash()`` which is PYTHONHASHSEED-randomized —
        # so the same key_id picks the same stripe across processes/runs, keeping
        # both per-key mutual exclusion and cross-process simulation replay stable.
        return self._locks[zlib.crc32(key_id.encode("utf-8")) % len(self._locks)]

    # ....................... #

    def _deadline(self, ttl: timedelta | None) -> float | None:
        """A monotonic deadline *ttl* from now, or ``None`` when no TTL."""

        if ttl is None:
            return None

        return current_time_source().monotonic() + ttl.total_seconds()

    # ....................... #

    def _is_expired(self, expires_at: float | None) -> bool:
        """Whether a cached key's deadline has passed (always ``False`` with no TTL)."""

        return expires_at is not None and (current_time_source().monotonic() >= expires_at)

    # ....................... #

    def _cached_dek(self, key: _DecKey) -> KeyedAead | None:
        """Return a fresh unwrapped data key (bound into its cipher) from the cache, or ``None``.

        Drops the entry on a TTL miss so the next resolution re-unwraps through the KMS
        (which re-validates the KEK), bounding a rotated/revoked key's live window.
        """

        entry = _lru_get(self._dec_cache, key)

        if entry is None:
            return None

        if self._is_expired(entry.expires_at):
            del self._dec_cache[key]
            return None

        return entry.cipher

    # ....................... #

    def _store_dek(self, key: _DecKey, cipher: KeyedAead) -> None:
        _lru_put(
            self._dec_cache,
            key,
            _CachedDek(cipher, self._deadline(self._budget.decrypt_ttl)),
            cap=self.decrypt_cache_max,
        )

    # ....................... #

    def _enc_key(self, key_ref: KeyRef) -> _EncKey:
        return (key_ref.key_id, key_ref.version, self._suites.issue_whole.id)

    # ....................... #

    def _fits(self, active: _ActiveDataKey, size: int) -> bool:
        """Whether a cached active key may seal *size* more bytes: one more use and those bytes
        within its budget, and its TTL not passed."""

        max_bytes = self._budget.encrypt_max_bytes

        return (
            active.uses < self._budget.encrypt_max_uses
            and (max_bytes is None or active.sealed + size <= max_bytes)
            and not self._is_expired(active.expires_at)
        )

    # ....................... #

    def _retire(
        self,
        enc_key: _EncKey,
        retired: _ActiveDataKey,
        size: int,
    ) -> _ActiveDataKey | None:
        """Retire *retired*, and make its spare the active key if *size* bytes fit it.

        :returns: The spare, now cached as the active key, or ``None`` when there is none
            that fits.
        """

        self._n_budget_rotations += 1
        del self._enc_cache[enc_key]
        spare = retired.spare

        if spare is None or not self._fits(spare, size):
            return None

        _lru_put(self._enc_cache, enc_key, spare, cap=self.enc_cache_max)

        return spare

    # ....................... #

    def _needs_spare(self, active: _ActiveDataKey) -> bool:
        """Whether a warm must leave *active* a spare: under a byte bound, once *active* has
        sealed anything, a value within the bound may not fit it, and a synchronous seal that
        cannot generate a key itself would then fail. A spare is never older than its key, so
        it outlives the key's TTL and needs no check of its own here."""

        return (
            self._budget.encrypt_max_bytes is not None
            and active.sealed > 0
            and active.spare is None
            and not (
                isinstance(self.kms, SyncKeyManagementPort)
                and isinstance(self.directory, SyncKeyDirectoryPort)
            )
        )

    # ....................... #

    def _refuse_over_budget(self, size: int) -> None:
        """Refuse, before any key is looked up, a value no data key may seal whole."""

        max_bytes = self._budget.encrypt_max_bytes

        if max_bytes is not None and size > max_bytes:
            raise _over_budget(size, max_bytes)

    # ....................... #

    def _refuse_v2_payload(self, issue: Any, size: int) -> None:
        if issue.encoding == "fzev2" and size > int(issue.limits["max_payload"]):
            raise exc.validation(
                "Value exceeds the suite's max_payload",
                code="core.crypto.envelope_noncanonical",
            )

    # ....................... #

    def _known_key_ref(self, scope: str | None) -> KeyRef | None:
        """*scope*'s resolved key reference while it is fresh, else ``None`` (read again)."""

        entry = _lru_get(self._tenant_key, scope)

        if entry is None:
            return None

        if self._is_expired(entry.expires_at):
            del self._tenant_key[scope]
            self._forgotten = max(self._forgotten, entry.started)
            return None

        return entry.key_ref

    # ....................... #

    def _start_lookup(self) -> int:
        self._lookups += 1
        return self._lookups

    # ....................... #

    def _remember_key_ref(
        self,
        scope: str | None,
        key_ref: KeyRef,
        *,
        started: int | None = None,
    ) -> None:
        """Remember *scope*'s answer unless a lookup that started later already answered,
        even one whose answer has since been dropped (see ``_forgotten``).

        *started* is the number :meth:`_start_lookup` gave the lookup; a synchronous lookup
        passes none and takes one now, since nothing ran between its read and this call.
        """

        started = self._start_lookup() if started is None else started
        entry = self._tenant_key.get(scope)
        newest = self._forgotten if entry is None else entry.started

        if newest > started:
            return

        self._tenant_key[scope] = _ResolvedKey(
            key_ref, self._deadline(self._budget.decrypt_ttl), started
        )
        self._tenant_key.move_to_end(scope)

        while len(self._tenant_key) > self.enc_cache_max:
            _, dropped = self._tenant_key.popitem(last=False)
            self._forgotten = max(self._forgotten, dropped.started)

    # ....................... #

    async def _resolve_key_ref(self, tenant: TenantIdentity | None) -> KeyRef:
        generation, started = self._generation, self._start_lookup()
        key_ref = await self.directory.resolve(tenant)

        # A purge while the directory answered: serve this call, remember nothing.
        if generation == self._generation:
            self._remember_key_ref(_scope(tenant), key_ref, started=started)

        return key_ref

    # ....................... #

    async def _sealing_key(
        self,
        tenant: TenantIdentity | None,
        *,
        consume: bool = True,
        size: int = 0,
    ) -> _ActiveDataKey:
        """*tenant*'s key and its active data key, resolved once more across a revoke."""

        for _ in range(2):
            # Read before the key lookup: a revoke while the directory answers drops it too.
            fence = self._fence
            key_ref = await self._resolve_key_ref(tenant)
            active = await self._active_data_key(
                key_ref, _scope(tenant), fence=fence, consume=consume, size=size
            )

            if active is not None:
                return active

        raise _revoked()

    # ....................... #

    async def encrypt(
        self,
        plaintext: bytes,
        *,
        tenant: TenantIdentity | None,
        aad: bytes = b"",
    ) -> bytes:
        """Encrypt *plaintext* under *tenant*'s key, returning a packed envelope.

        :raises CoreException: ``validation`` ``core.crypto.value_over_budget``, before any
            KMS call, when *plaintext* is longer than :attr:`DataKeyBudget.encrypt_max_bytes`.
        """

        issue = self._suites.issue_whole
        opener = self._suites.opener_for_issue(issue)
        self._admit("issue", issue.id, chunked=False)
        self._refuse_over_budget(len(plaintext))
        self._refuse_v2_payload(issue, len(plaintext))
        dek = await self._sealing_key(tenant, size=len(plaintext))
        # Asked again: the floor may have tightened while the key was out.
        self._admit("issue", issue.id, chunked=False)

        if issue.encoding == "fzev2":
            nonce = fresh_nonce(int(issue.parameters["nonce"]))
            header = pack_whole_header(
                issue,
                key_namespace=self._key_namespace,
                key_id=dek.key_id,
                key_version=dek.key_version,
                wrapped_dek=dek.wrapped,
                nonce=nonce,
            )
            _, ciphertext = dek.cipher.seal(
                plaintext=plaintext, aad=whole_aad(header, aad), nonce=nonce
            )
            return header + ciphertext

        nonce, ciphertext = dek.cipher.seal(plaintext=plaintext, aad=aad)

        envelope = EncryptedEnvelope(
            alg=opener.algorithm,
            key_id=dek.key_id,
            key_version=dek.key_version,
            nonce=nonce,
            wrapped_dek=dek.wrapped,
            ciphertext=ciphertext,
        )

        return pack_envelope(envelope)

    # ....................... #

    async def decrypt(
        self,
        blob: bytes,
        *,
        aad: bytes = b"",
        tenant: TenantIdentity | None = None,
    ) -> bytes:
        """Decrypt a packed envelope; the key is resolved from the envelope itself.

        The envelope's key id is authorized against the call's scope before any cache
        lookup or KMS unwrap (confused-deputy guard): *tenant*'s current or previous key,
        or for ``None`` the deployment's — the key the directory resolves for no tenant,
        or its previous one. A value with no scope at all opens only through
        :meth:`decrypt_unscoped`. Before that, its suite is checked against :attr:`policy`,
        and it is opened with that suite's AEAD alone.
        """

        envelope = parse_envelope(blob)
        aead = self._suites.aead_for(envelope.suite, chunked=False)
        self._admit("read", envelope.suite, chunked=False)
        cipher = await self._unwrap(envelope, aead, tenant=tenant)
        # Asked again: the floor may have tightened while the key was out.
        self._admit("read", envelope.suite, chunked=False)
        open_aad = whole_aad(envelope.associated_prefix, aad) if envelope.associated_prefix else aad

        return cipher.open(nonce=envelope.nonce, ciphertext=envelope.ciphertext, aad=open_aad)

    # ....................... #

    async def decrypt_unscoped(self, blob: bytes, *, aad: bytes = b"") -> bytes:
        """Decrypt a packed envelope with no scope: the key id is not authorized.

        For a decoder that honestly has no tenant to name, such as a workflow worker
        decoding payloads sealed under many tenants' keys. Each call is counted
        (``unscoped_decrypts`` in :meth:`stats`), and its data keys are cached apart from
        every scoped call's, so it neither serves nor is served by them. On no port: a
        decoder discovers it on the concrete keyring.
        """

        self._n_unscoped += 1
        envelope = parse_envelope(blob)
        aead = self._suites.aead_for(envelope.suite, chunked=False)
        self._admit("read", envelope.suite, chunked=False)
        key = _dec_key(_UNSCOPED, envelope)
        cipher = await self._fill_dek(key, envelope, aead, fence=self._fence)

        if cipher is None:  # a revoke fenced the fill: unwrap once more
            cipher = await self._fill_dek(key, envelope, aead, fence=self._fence)

        if cipher is None:
            raise _revoked()

        # Asked again: the floor may have tightened while the key was out.
        self._admit("read", envelope.suite, chunked=False)
        open_aad = whole_aad(envelope.associated_prefix, aad) if envelope.associated_prefix else aad

        return cipher.open(nonce=envelope.nonce, ciphertext=envelope.ciphertext, aad=open_aad)

    # ....................... #

    async def encrypt_stream(
        self,
        plaintext: AsyncIterator[bytes],
        *,
        tenant: TenantIdentity | None,
        aad: bytes = b"",
        chunk_size: int = DEFAULT_CHUNK_SIZE,
    ) -> AsyncIterator[bytes]:
        """Encrypt *plaintext* as a chunked-AEAD stream (bounded to one chunk in memory).

        One fresh data key is generated for the whole stream and wrapped in the header; each
        re-chunked piece is sealed under it with an AAD binding *aad* plus the chunk's
        position and terminator flag. A v2 stream derives each frame's nonce from its
        ``stream_nonce`` and index, so the suite asserts the fresh key per stream invariant.

        :param chunk_size: Plaintext bytes per chunk, in ``[1, DEFAULT_MAX_CHUNK_SIZE]``
            (``chunked_bad_chunk_size`` outside it), so every reader at its default
            ceiling can open the stream.
        :raises CoreException: ``unavailable`` ``core.crypto.key_revoked`` at the next
            chunk once :meth:`revoke` runs, the data key's arrival included, and in place
            of the KMS call's own error when that call fails across a revoke.
        :raises CoreException: ``validation`` ``core.crypto.value_over_budget`` at the chunk
            that would pass :attr:`DataKeyBudget.stream_max_chunks`.
        """

        issue = self._suites.issue_chunked

        if issue is None:
            raise exc.internal("keyring has no chunked issue suite")

        opener = self._suites.opener_for_issue(issue)
        is_v2 = issue.encoding == "fzec2"
        self._admit("issue", issue.id, chunked=True)
        fence = self._fence
        max_chunks = self._budget.stream_max_chunks

        if chunk_size < 1 or chunk_size > DEFAULT_MAX_CHUNK_SIZE:
            raise exc.validation(
                f"Chunk size must be in [1, {DEFAULT_MAX_CHUNK_SIZE}], got {chunk_size}",
                code="core.crypto.chunked_bad_chunk_size",
            )

        key_ref = await self._resolve_key_ref(tenant)

        try:
            # A fresh data key per stream, never cached: fzec2's derived frame nonces
            # depend on no two streams sharing a key.
            data_key = await self.kms.generate_data_key(key_ref)

        except Exception:
            self._check_fence(fence)  # a revoke during the call outranks its failure
            raise

        self._n_generated += 1
        self._check_fence(fence)

        if is_v2:
            max_frames = int(issue.limits["max_frames"])
            stream_nonce = fresh_nonce(int(issue.parameters["nonce"]))
            header = pack_chunked_header_v2(
                issue,
                key_namespace=self._key_namespace,
                key_id=data_key.key_id,
                key_version=data_key.key_version,
                wrapped_dek=data_key.wrapped,
                chunk_size=chunk_size,
                stream_nonce=stream_nonce,
            )
            yield header.associated_prefix
            keyed = bind_aead(opener, data_key.plaintext)
            index = 0

            async for chunk, is_final in _rechunk(plaintext, chunk_size):
                self._check_chunk(fence)

                if max_chunks is not None and index >= max_chunks:
                    raise _stream_over_budget(max_chunks)

                if index >= max_frames:
                    raise exc.validation(
                        "Chunk stream reaches the suite's max_frames",
                        code="core.crypto.envelope_noncanonical",
                    )

                _, ciphertext = keyed.seal(
                    plaintext=chunk,
                    aad=chunk_frame_aad(
                        header.associated_prefix, aad, index=index, is_final=is_final
                    ),
                    nonce=chunk_frame_nonce(stream_nonce, index),
                )

                if is_final:
                    yield b"\x01" + len(chunk).to_bytes(4, "big") + ciphertext
                else:
                    yield b"\x00" + ciphertext
                index += 1

            return

        yield pack_chunked_header(
            ChunkedHeader(
                alg=opener.algorithm,
                key_id=data_key.key_id,
                key_version=data_key.key_version,
                wrapped_dek=data_key.wrapped,
                chunk_size=chunk_size,
            )
        )

        index = 0

        async for chunk, is_final in _rechunk(plaintext, chunk_size):
            self._check_chunk(fence)

            if max_chunks is not None and index >= max_chunks:
                raise _stream_over_budget(max_chunks)

            yield seal_chunk(
                opener,
                key=data_key.plaintext,
                base_aad=aad,
                index=index,
                is_final=is_final,
                plaintext=chunk,
            )
            index += 1

    # ....................... #

    async def decrypt_stream(
        self,
        ciphertext: AsyncIterator[bytes],
        *,
        aad: bytes = b"",
        tenant: TenantIdentity | None = None,
    ) -> AsyncIterator[bytes]:
        """Decrypt a chunked-AEAD stream, yielding plaintext one chunk at a time.

        The header's suite is checked against :attr:`policy` and its key id authorized
        against the call's scope (as in :meth:`decrypt`) before the data key is unwrapped,
        and every chunk is opened with that suite's AEAD. A stream that ends without a terminating chunk
        (truncation) or carries trailing bytes after it is rejected, and one in flight when
        :meth:`revoke` runs raises ``core.crypto.key_revoked`` at its next chunk.
        """

        self._drop_expired()
        fence = self._fence
        iterator = ciphertext.__aiter__()
        prefix = bytearray()

        while len(prefix) < 5:
            try:
                piece = await anext(iterator)
            except StopAsyncIteration:
                break

            prefix.extend(piece)

        if len(prefix) < 5:
            raise exc.validation(
                "Chunked stream ended before its header was complete",
                code="core.crypto.chunked_truncated",
            )

        if prefix[:4] != b"FZEc":
            raise exc.validation(
                "Not a chunked-AEAD stream (missing magic marker)",
                code="core.crypto.chunked_bad_magic",
            )

        first = bytes(prefix)
        version = prefix[4]

        if version == 2:
            async for chunk in self._decrypt_stream_v2(
                iterator, first=first, fence=fence, aad=aad, tenant=tenant
            ):
                yield chunk
            return

        if version != 1:
            raise exc.validation(
                f"Unsupported chunked scheme version {version}",
                code="core.crypto.chunked_unsupported_scheme",
                details={"scheme": version, "supported": 1},
            )

        async for chunk in self._decrypt_stream_v1(
            iterator, first=first, fence=fence, aad=aad, tenant=tenant
        ):
            yield chunk

    # ....................... #

    async def _decrypt_stream_v1(
        self,
        ciphertext: AsyncIterator[bytes],
        *,
        first: bytes,
        fence: int,
        aad: bytes,
        tenant: TenantIdentity | None,
    ) -> AsyncIterator[bytes]:
        reader = ChunkedStreamReader(max_chunk_size=self.max_chunk_size)
        header: ChunkedHeader | None = None
        aead: Aead | None = None
        dek: bytes | None = None
        index = 0
        seen_final = False

        pending: bytes | None = first

        while True:
            if pending is not None:
                piece, pending = pending, None
            else:
                try:
                    piece = await anext(ciphertext)
                except StopAsyncIteration:
                    break

            reader.feed(piece)

            if header is None:
                header = reader.take_header()

                if header is None:
                    continue

                suite = v1_suite(header.alg, chunked=True).id
                aead = self._suites.aead_for(suite, chunked=True)
                self._admit("read", suite, chunked=True)
                await self._authorize_key_id_value(header.key_id, tenant)

                try:
                    dek = await self.kms.unwrap_data_key(
                        wrapped=header.wrapped_dek,
                        key_ref=KeyRef(key_id=header.key_id, version=header.key_version),
                    )

                except Exception:
                    self._check_fence(fence)  # a revoke during the call outranks its failure
                    raise

                self._n_unwrapped += 1
                self._check_fence(fence)

            for frame in reader.take_frames():
                if seen_final:
                    raise exc.validation(
                        "Chunked stream carries a frame after its final chunk",
                        code="core.crypto.chunked_trailing_data",
                    )

                self._check_chunk(fence)

                yield open_chunk(
                    aead,  # type: ignore[arg-type]  # set once the header is parsed
                    key=dek,  # type: ignore[arg-type]  # set once the header is parsed
                    base_aad=aad,
                    index=index,
                    frame=frame,
                )
                index += 1
                seen_final = frame.is_final

        if header is None:
            raise exc.validation(
                "Chunked stream ended before its header was complete",
                code="core.crypto.chunked_truncated",
            )

        if not seen_final:
            raise exc.validation(
                "Chunked stream ended without a final chunk (truncated)",
                code="core.crypto.chunked_truncated",
            )

        if reader.has_buffered_bytes():
            raise exc.validation(
                "Chunked stream carries trailing bytes after its final chunk",
                code="core.crypto.chunked_trailing_data",
            )

    # ....................... #

    async def _decrypt_stream_v2(
        self,
        ciphertext: AsyncIterator[bytes],
        *,
        first: bytes,
        fence: int,
        aad: bytes,
        tenant: TenantIdentity | None,
    ) -> AsyncIterator[bytes]:
        reader = ChunkedStreamReaderV2(max_chunk_size=self.max_chunk_size)
        header: ChunkedHeaderV2 | None = None
        aead: Aead | None = None
        dek: bytes | None = None
        index = 0
        seen_final = False

        pending: bytes | None = first

        while True:
            if pending is not None:
                piece, pending = pending, None
            else:
                try:
                    piece = await anext(ciphertext)
                except StopAsyncIteration:
                    break

            reader.feed(piece)

            if header is None:
                header = reader.take_header()

                if header is None:
                    continue

                aead = self._suites.aead_for(header.suite, chunked=True)
                self._admit("read", header.suite, chunked=True)
                await self._authorize_key_id_value(header.key_id, tenant)

                try:
                    dek = await self.kms.unwrap_data_key(
                        wrapped=header.wrapped_dek,
                        key_ref=KeyRef(key_id=header.key_id, version=header.key_version),
                    )

                except Exception:
                    self._check_fence(fence)  # a revoke during the call outranks its failure
                    raise

                self._n_unwrapped += 1
                self._check_fence(fence)

            for frame in reader.take_frames():
                if seen_final:
                    raise exc.validation(
                        "Chunked stream carries a frame after its final chunk",
                        code="core.crypto.chunked_trailing_data",
                    )

                if index >= header.max_frames:
                    raise exc.validation(
                        "Chunk frame index is at or past the suite's max_frames",
                        code="core.crypto.envelope_noncanonical",
                    )

                self._check_chunk(fence)

                yield open_chunk_v2(
                    aead,  # type: ignore[arg-type]
                    key=dek,  # type: ignore[arg-type]
                    header=header,
                    caller_aad=aad,
                    index=index,
                    frame=frame,
                )
                index += 1
                seen_final = frame.is_final

        if header is None:
            raise exc.validation(
                "Chunked stream ended before its header was complete",
                code="core.crypto.chunked_truncated",
            )

        if not seen_final:
            raise exc.validation(
                "Chunked stream ended without a final chunk (truncated)",
                code="core.crypto.chunked_truncated",
            )

        if reader.has_buffered_bytes():
            raise exc.validation(
                "Chunked stream carries trailing bytes after its final chunk",
                code="core.crypto.chunked_trailing_data",
            )

    # ....................... #

    async def open_chunked_stream(
        self,
        header_bytes: bytes,
        *,
        aad: bytes = b"",
        tenant: TenantIdentity | None = None,
    ) -> _ChunkedStreamOpener:
        """Parse a chunked header and return a random-access opener (data key unwrapped once).

        Handles both v1 and v2 headers; the header's key id is authorized against the call's
        scope (confused-deputy guard) before the KMS unwrap. A revoke while the KMS call is
        out raises ``core.crypto.key_revoked`` and returns no opener; the opener raises it at
        its next frame once :meth:`revoke` runs.
        """

        self._drop_expired()
        fence = self._fence
        is_v2 = len(header_bytes) >= 5 and header_bytes[:4] == b"FZEc" and header_bytes[4] == 2

        if is_v2:
            header_v2, header_len = parse_chunked_header_v2(
                header_bytes, max_chunk_size=self.max_chunk_size
            )
            suite = header_v2.suite
            key_id = header_v2.key_id
            key_version = header_v2.key_version
            wrapped_dek = header_v2.wrapped_dek
            chunk_size = header_v2.chunk_size
            aead = self._suites.aead_for(suite, chunked=True)
        else:
            header, header_len = unpack_chunked_header(
                header_bytes, max_chunk_size=self.max_chunk_size
            )
            suite = v1_suite(header.alg, chunked=True).id
            key_id = header.key_id
            key_version = header.key_version
            wrapped_dek = header.wrapped_dek
            chunk_size = header.chunk_size
            header_v2 = None
            aead = self._suites.aead_for(suite, chunked=True)

        self._admit("read", suite, chunked=True)
        await self._authorize_key_id_value(key_id, tenant)

        try:
            dek = await self.kms.unwrap_data_key(
                wrapped=wrapped_dek,
                key_ref=KeyRef(key_id=key_id, version=key_version),
            )

        except Exception:
            self._check_fence(fence)  # a revoke during the call outranks its failure
            raise

        self._n_unwrapped += 1
        self._check_fence(fence)

        return _ChunkedStreamOpener(
            aead=aead,
            dek=dek,
            aad=aad,
            chunk_size=chunk_size,
            header_len=header_len,
            ring=self,
            fence=fence,
            suite=str(suite),
            is_v2=is_v2,
            tag_size=header_v2.tag_size if header_v2 is not None else 16,
            v2_header=header_v2,
        )

    # ....................... #

    async def warm(self, tenant: TenantIdentity | None) -> None:
        """Pre-resolve *tenant*'s active data key so a later (a)sync encrypt pays no KMS call.

        Prefetch only — it does **not** spend an encryption from the key's
        :attr:`budget`, so warming a key one use short of the limit
        still leaves room for the encrypt the warm was preparing for. It returns once a
        sync encrypt for *tenant* would hit, and runs once more if a purge, a revoke or a
        TTL took what it filled meanwhile. It cannot know the size of the values to come, so
        under :attr:`DataKeyBudget.encrypt_max_bytes`, once the key has sealed anything, it
        also generates the next key, which the first sync encrypt the key cannot fit takes in
        its place: a value within the bound never fails for want of a fresh key.

        :raises CoreException: ``unavailable`` ``core.crypto.cache_purged`` when its second
            run leaves no hit either.
        """

        scope = _scope(tenant)

        for _ in range(2):
            await self._sealing_key(tenant, consume=False)

            key_ref = self._known_key_ref(scope)
            active = None if key_ref is None else _lru_get(self._enc_cache, self._enc_key(key_ref))

            if active is not None and self._fits(active, 0) and not self._needs_spare(active):
                return

        raise _purged()

    # ....................... #

    async def ensure_unwrapped(
        self,
        envelopes: Iterable[ParsedEnvelope | EncryptedEnvelope],
        *,
        tenant: TenantIdentity | None = None,
    ) -> None:
        """Unwrap and cache the data keys for *envelopes* so sync decrypts hit.

        The read pre-pass: with per-tenant data-key reuse a result set carries
        only a handful of distinct wrapped keys, so this is a few KMS calls
        regardless of row count. A same-process read-after-write is already a
        cache hit and unwraps nothing. Each envelope's key id is authorized against
        the call's scope (as in :meth:`decrypt`) on hits and misses alike, and the keys
        are cached under that scope: a sync decrypt finds them only when it names the
        same one. It returns once every key is cached under that scope, and runs the batch
        once more if a purge, a revoke or a TTL took any of them meanwhile. Every envelope's
        suite is checked against :attr:`policy` first, so a batch holding one the keyring may
        not read is refused before any key check or KMS call.

        A recovery grant that has ended is dropped after each run's last await, on the loop,
        so one that ends while a key check or a KMS call is out is dropped too: a revoke that
        runs empties the cache and the batch runs once more, and a snapshot taken next judges
        the floor as held.

        :raises CoreException: ``unavailable`` ``core.crypto.cache_purged`` when its second
            run leaves a key uncached too.
        """

        floor = self._floor
        scope = _scope(tenant)
        batch = [_as_parsed(envelope) for envelope in envelopes]
        aeads = [self._suites.aead_for(envelope.suite, chunked=False) for envelope in batch]

        for _ in range(2):
            for envelope, aead in zip(batch, aeads, strict=True):
                fence = self._fence
                await self._authorize_key_id(envelope, tenant)

                if self._cached_dek(_dec_key(scope, envelope)) is None:
                    await self._unwrap(envelope, aead, tenant=tenant, authorized_under=fence)

            if floor is not None and floor.restricting:
                floor.drop_expired()

            if all(self._cached_dek(_dec_key(scope, e)) is not None for e in batch):
                return

        raise _purged()

    # ....................... #

    def encrypt_sync(
        self,
        plaintext: bytes,
        *,
        tenant: TenantIdentity | None,
        aad: bytes = b"",
    ) -> bytes:
        """Encrypt against the warmed cache (no awaits); requires a prior :meth:`warm`.

        Seals under the key the scope's last lookup found (a :meth:`warm`, an async seal or
        a key check), so a directory repoint reaches it at the next :meth:`warm`, which the
        field codec runs before each encode. With a TTL the lookup also expires. A key check
        that finds a repointed key remembers it with no active key behind it, so this raises
        ``cipher_not_warm`` until that :meth:`warm` rather than seal under the replaced key.

        Under a fully synchronous key backend (a :class:`SyncKeyManagementPort` KMS
        *and* a :class:`SyncKeyDirectoryPort` directory — the mock wiring), a cache
        miss is filled inline instead of raising, since generating the data key is
        pure computation. A real KMS never qualifies, so the pre-pass discipline is
        unchanged in production: a key whose uses run out mid-batch, or whose bytes run out
        with no spare left from the last :meth:`warm`, raises ``cipher_not_warm`` until the
        next :meth:`warm` there.

        :raises CoreException: ``validation`` ``core.crypto.value_over_budget`` when
            *plaintext* is longer than :attr:`DataKeyBudget.encrypt_max_bytes`.
        """

        issue = self._suites.issue_whole
        opener = self._suites.opener_for_issue(issue)
        self._admit("issue", issue.id, chunked=False)
        size = len(plaintext)
        self._refuse_over_budget(size)
        self._refuse_v2_payload(issue, size)
        scope = _scope(tenant)
        remembered = scope in self._tenant_key
        key_ref = self._known_key_ref(scope)
        active: _ActiveDataKey | None = None
        filled = False

        if key_ref is not None:
            enc_key = self._enc_key(key_ref)
            active = _lru_get(self._enc_cache, enc_key)

            if active is not None and not self._fits(active, size):
                active = self._retire(enc_key, active, size)

        if active is None:
            # A remembered lookup that reads as unknown is one its TTL just dropped.
            active = self._fill_active_sync(tenant, size, lapsed=remembered and key_ref is None)
            filled = True

        if active is None:
            self._n_cold += 1
            raise _not_warm("encrypt")

        if not filled:
            self._n_enc_hits += 1
            self._seed(scope, active)

        active.uses += 1
        active.sealed += size

        if issue.encoding == "fzev2":
            nonce = fresh_nonce(int(issue.parameters["nonce"]))
            header = pack_whole_header(
                issue,
                key_namespace=self._key_namespace,
                key_id=active.key_id,
                key_version=active.key_version,
                wrapped_dek=active.wrapped,
                nonce=nonce,
            )
            _, ciphertext = active.cipher.seal(
                plaintext=plaintext, aad=whole_aad(header, aad), nonce=nonce
            )
            return header + ciphertext

        nonce, ciphertext = active.cipher.seal(plaintext=plaintext, aad=aad)

        return pack_envelope(
            EncryptedEnvelope(
                alg=opener.algorithm,
                key_id=active.key_id,
                key_version=active.key_version,
                nonce=nonce,
                wrapped_dek=active.wrapped,
                ciphertext=ciphertext,
            )
        )

    # ....................... #

    def decrypt_sync(
        self,
        blob: bytes,
        *,
        aad: bytes = b"",
        tenant: TenantIdentity | None = None,
    ) -> bytes:
        """Decrypt against the warmed cache (no awaits); requires a prior unwrap.

        A same-process read-after-write under the same scope hits the cache seeded at
        encrypt time; otherwise call :meth:`ensure_unwrapped` for the rows first, with the
        same *tenant*. Only data keys cached under this call's scope (*tenant*'s, or the
        deployment's for ``None``) answer it.
        """

        return self.decrypt_envelope_sync(parse_envelope(blob), aad=aad, tenant=tenant)

    # ....................... #

    def decrypt_envelope_sync(
        self,
        envelope: ParsedEnvelope | EncryptedEnvelope,
        *,
        aad: bytes = b"",
        tenant: TenantIdentity | None = None,
    ) -> bytes:
        """:meth:`decrypt_sync` for an envelope the caller already parsed.

        The envelope's suite is checked against :attr:`policy` before the cache is read.
        """

        parsed = _as_parsed(envelope)

        if parsed.suite not in self._suites.readable_whole:
            self._suites.aead_for(parsed.suite, chunked=False)

        if self._floor is not None:  # the per-field path: no call without a floor
            self._admit("read", parsed.suite, chunked=False)

        cipher = self._cached_dek(_dec_key(_scope(tenant), parsed))

        if cipher is None:
            self._n_cold += 1
            raise _not_warm("decrypt")

        self._n_dec_hits += 1
        open_aad = whole_aad(parsed.associated_prefix, aad) if parsed.associated_prefix else aad

        return cipher.open(nonce=parsed.nonce, ciphertext=parsed.ciphertext, aad=open_aad)

    # ....................... #
    # synchronous fill — only under a computation-only key backend (the mock wiring)

    def sync_fill_available(self) -> bool:
        """Whether the sync methods can fill a cache miss inline (the KMS computes, not calls).

        Discovered by the encrypting codec to decide whether a synchronous decode may
        run its pre-pass synchronously; ``False`` for every real KMS, keeping the async
        pre-pass mandatory in production.
        """

        return isinstance(self.kms, SyncKeyManagementPort)

    # ....................... #

    def ensure_unwrapped_sync(
        self,
        envelopes: Iterable[ParsedEnvelope | EncryptedEnvelope],
        *,
        tenant: TenantIdentity | None = None,
    ) -> None:
        """Synchronous twin of :meth:`ensure_unwrapped` for a computation-only KMS.

        Runs the same per-envelope key-ownership authorization — a warm cache never
        bypasses it — then unwraps misses inline through the sync KMS, caching them under
        the call's scope. A no-op when the KMS is I/O-bound (the sync decrypt then hits the
        warmed cache or raises ``cipher_not_warm`` exactly as before), so only the
        mock-style wiring ever takes this path.
        """

        kms = self.kms

        if not isinstance(kms, SyncKeyManagementPort):
            return

        scope = _scope(tenant)
        suites = self._suites
        batch = tuple(_as_parsed(envelope) for envelope in envelopes)

        readable = suites.readable_whole

        for envelope in batch:  # every suite is checked before the first key check
            if envelope.suite not in readable:
                suites.aead_for(envelope.suite, chunked=False)

        for envelope in batch:
            self._authorize_key_id_sync(envelope.key_id, tenant)
            key = _dec_key(scope, envelope)

            if self._cached_dek(key) is None:
                dek = kms.unwrap_data_key_sync(
                    wrapped=envelope.wrapped_dek,
                    key_ref=KeyRef(key_id=envelope.key_id, version=envelope.key_version),
                )
                self._n_unwrapped += 1
                aead = suites.aead_for(envelope.suite, chunked=False)
                self._store_dek(key, bind_aead(aead, dek))

    # ....................... #

    def _fill_active_sync(
        self,
        tenant: TenantIdentity | None,
        size: int,
        *,
        lapsed: bool,
    ) -> _ActiveDataKey | None:
        """Resolve *tenant*'s key inline and the active data key a *size*-byte seal takes, or
        ``None`` when not possible.

        Requires both halves of the synchronous opt-in — a :class:`SyncKeyManagementPort`
        KMS *and* a :class:`SyncKeyDirectoryPort` directory — since a sync encrypt needs
        the tenant's key reference before it can generate. No fill lock: the sync path
        runs on one thread with no suspension point, so there is nothing to race.

        A scope's lookup expires with the decrypt TTL, which can be shorter than the active
        key's own. When the lookup *lapsed* that way, a cached key the seal fits under is used
        and counted as a hit, and one it does not fit is retired, before any key is generated.
        Otherwise the fill generates a key, as it always has.
        """

        kms = self.kms
        directory = self.directory

        if not isinstance(kms, SyncKeyManagementPort) or not isinstance(
            directory, SyncKeyDirectoryPort
        ):
            return None

        scope = _scope(tenant)
        key_ref = directory.resolve_sync(tenant)
        self._remember_key_ref(scope, key_ref)
        enc_key = self._enc_key(key_ref)
        cached = _lru_get(self._enc_cache, enc_key) if lapsed else None

        if cached is not None and not self._fits(cached, size):
            cached = self._retire(enc_key, cached, size)

        if cached is not None:
            self._n_enc_hits += 1
            self._seed(scope, cached)
            return cached

        data_key = kms.generate_data_key_sync(key_ref)
        self._n_generated += 1
        issue = self._suites.issue_whole
        cipher = bind_aead(self._suites.opener_for_issue(issue), data_key.plaintext)

        active = _ActiveDataKey(
            cipher=cipher,
            wrapped=data_key.wrapped,
            key_id=data_key.key_id,
            key_version=data_key.key_version,
            suite=issue.id,
            uses=0,
            expires_at=self._deadline(self._budget.encrypt_ttl),
            opens_until=self._deadline(self._longest_ttl()),
        )
        _lru_put(self._enc_cache, enc_key, active, cap=self.enc_cache_max)
        self._seed(scope, active)

        return active

    # ....................... #

    def _seed(self, scope: str | None, active: _ActiveDataKey) -> None:
        """Cache *active*'s cipher for opens in *scope*, the sealing call's.

        Run on every seal, fresh key or cached, so each scope sealing under a shared key reads
        its own writes back. The scope resolved the key itself, which authorizes it. The entry
        lives for the decrypt TTL from this seal, so a write reads back however late in the
        key's life it was sealed, but never past :attr:`_ActiveDataKey.opens_until`, so no copy
        outlives the longer TTL from the fill. A present entry that lives longer, such as one
        an unwrap left, is kept.
        """

        key = (scope, active.key_id, active.key_version, active.suite, active.wrapped)
        expires_at = self._deadline(self._budget.decrypt_ttl)

        if expires_at is None or (
            active.opens_until is not None and active.opens_until < expires_at
        ):
            expires_at = active.opens_until

        present = _lru_get(self._dec_cache, key)

        if present is not None and (
            present.expires_at is None
            or (expires_at is not None and present.expires_at >= expires_at)
        ):
            return

        entry = _CachedDek(active.cipher, expires_at)
        _lru_put(self._dec_cache, key, entry, cap=self.decrypt_cache_max)

    # ....................... #

    def _authorize_key_id_sync(self, key_id: str, tenant: TenantIdentity | None) -> None:
        """The key-id/scope confused-deputy guard on the synchronous fill path.

        Mirrors :meth:`_authorize_key_id_value`, resolving through the directory's
        synchronous surface. Fails **closed** with ``cipher_not_warm`` — demanding the
        async pre-pass — whenever the directory cannot answer without awaiting (an
        async-only ``resolve``, or an async-only migration overlap), so the guard is
        never skipped and never wrongly refuses a mid-migration envelope.
        """

        scope = _scope(tenant)
        expected = self._known_key_ref(scope)

        if expected is None:
            directory = self.directory

            if not isinstance(directory, SyncKeyDirectoryPort):
                raise _not_warm("decrypt")

            expected = directory.resolve_sync(tenant)
            self._remember_key_ref(scope, expected)

        if key_id == expected.key_id:
            return

        if key_id == self._previous_key_id_sync(tenant):
            return

        # As on the async path, read the current key once more before refusing. A directory
        # that cannot answer without awaiting cannot confirm the refusal: ask for the async
        # pre-pass, which reads it again.
        directory = self.directory

        if not isinstance(directory, SyncKeyDirectoryPort):
            raise _not_warm("decrypt")

        expected = directory.resolve_sync(tenant)
        self._remember_key_ref(scope, expected)

        if key_id == expected.key_id:
            return

        raise _unauthorized()

    # ....................... #

    def _previous_key_id_sync(self, tenant: TenantIdentity | None) -> str | None:
        """*tenant*'s previous key id, resolved synchronously, else ``None``.

        A directory with an async-only overlap answer forces the async pre-pass
        (``cipher_not_warm``) rather than deciding the guard on a half-known state.
        """

        directory = self.directory

        if isinstance(directory, SyncKeyDirectoryWithPrevious):
            previous = directory.resolve_previous_sync(tenant)

            return None if previous is None else previous.key_id

        if isinstance(directory, KeyDirectoryWithPrevious):
            raise _not_warm("decrypt")

        return None

    # ....................... #

    def freeze_decryptor(
        self,
        envelopes: Iterable[ParsedEnvelope | EncryptedEnvelope],
        *,
        tenant: TenantIdentity | None = None,
    ) -> _FrozenFieldCipher:
        """Resolve *envelopes*' data keys into a thread-local snapshot for offloaded decrypt.

        Called on the event loop after :meth:`ensure_unwrapped` with the same *tenant*:
        reads each warmed data key cached under that scope out of the shared decrypt cache
        into a plain dict, so the returned cipher's :meth:`~_FrozenFieldCipher.decrypt_sync`
        does pure AEAD with no cache mutation — safe from a worker thread. A key still
        missing (never warmed under this scope) is left out; decrypting its blob then
        raises ``cipher_not_warm``, exactly as the live path would. The snapshot answers
        only calls naming its own scope, and stops with ``core.crypto.key_revoked`` once
        :meth:`revoke` runs; :meth:`purge` lets it finish. It judges the floor as
        :meth:`ensure_unwrapped` left it: a recovery grant that ended before then was dropped
        there."""

        # Read before the envelopes: a revoke while a lazy iterable runs stops the snapshot too.
        fence = self._fence
        scope = _scope(tenant)
        ciphers: dict[_DecKey, KeyedAead] = {}
        batch = [_as_parsed(envelope) for envelope in envelopes]

        for envelope in batch:  # every suite is checked before the first cache read
            self._suites.aead_for(envelope.suite, chunked=False)

        for envelope in batch:
            key = _dec_key(scope, envelope)

            if key not in ciphers:
                cipher = self._cached_dek(key)

                if cipher is not None:
                    ciphers[key] = cipher

        return _FrozenFieldCipher(ciphers=ciphers, ring=self, fence=fence)

    # ....................... #

    async def _active_data_key(
        self,
        key_ref: KeyRef,
        scope: str | None,
        *,
        fence: int,
        consume: bool = True,
        size: int = 0,
    ) -> _ActiveDataKey | None:
        """Resolve (and cache) the active data key for *key_ref*, or ``None`` if fenced.

        *consume* records that the caller will perform one encryption with the key, of
        *size* plaintext bytes: it reserves that use and those bytes, and bumps the cache-hit
        metric. A cached key they would not fit is retired for its spare, or a fresh one.
        :meth:`warm` passes ``consume=False`` to prefetch without spending budget — a
        non-consuming prefetch of a fresh key starts at ``uses=0`` so the encrypt it primes is
        the one that counts — and generates the spare a byte bound calls for.

        A seal, and a fresh key, seed the decrypt cache under *scope*, the sealing call's. A
        warm seeds no key it found cached, so it extends no read-back copy a seal left. A
        :meth:`purge` while the KMS call is out leaves the key serving this call only, and
        a :meth:`revoke` since *fence*, which the caller read before it resolved *key_ref*,
        drops it (``None``) for the caller to resolve *key_ref* once more.
        """

        enc_key = self._enc_key(key_ref)

        async with self._lock_for(key_ref.key_id):
            if fence != self._fence:
                self._n_fenced += 1
                return None

            cached = _lru_get(self._enc_cache, enc_key)

            if cached is not None and not self._fits(cached, size):
                cached = self._retire(enc_key, cached, size)

            if cached is not None and (consume or not self._needs_spare(cached)):
                if consume:
                    self._n_enc_hits += 1
                    cached.uses += 1
                    cached.sealed += size
                    self._seed(scope, cached)

                return cached

            generation = self._generation

            try:
                data_key = await self.kms.generate_data_key(key_ref)

            except Exception:
                if fence == self._fence:
                    raise

                self._n_fenced += 1
                return None  # a revoke during the call: resolve once more

            # count only an actual KMS round-trip, not a failed one
            self._n_generated += 1

            if fence != self._fence:
                self._n_fenced += 1
                return None

            issue = self._suites.issue_whole
            cipher = bind_aead(self._suites.opener_for_issue(issue), data_key.plaintext)

            active = _ActiveDataKey(
                cipher=cipher,
                wrapped=data_key.wrapped,
                key_id=data_key.key_id,
                key_version=data_key.key_version,
                suite=issue.id,
                uses=1 if consume else 0,
                sealed=size if consume else 0,
                expires_at=self._deadline(self._budget.encrypt_ttl),
                opens_until=self._deadline(self._longest_ttl()),
            )

            if generation != self._generation:
                self._n_fenced += 1
                return active

            # A warm readying the key after *cached*: it waits as the spare.
            if cached is not None:
                cached.spare = active
                return cached

            _lru_put(self._enc_cache, enc_key, active, cap=self.enc_cache_max)
            self._seed(scope, active)

            return active

    # ....................... #

    async def _unwrap(
        self,
        envelope: ParsedEnvelope | EncryptedEnvelope,
        aead: Aead,
        *,
        tenant: TenantIdentity | None,
        authorized_under: int | None = None,
    ) -> KeyedAead:
        # Authorize the key id against the call's scope *before* any cache lookup, so a
        # warm cached data key can never answer an envelope the scope is not entitled to.
        # The check is cheap and cached (``_tenant_key`` LRU). ``authorized_under`` is for
        # the one internal caller that already ran the check for this exact (envelope,
        # tenant) pair before its own cache lookup (``ensure_unwrapped``): the fence it
        # read before that check. Every other path keeps the default so a direct decrypt
        # can never reach an unwrap unauthorized.
        fence = self._fence if authorized_under is None else authorized_under

        if authorized_under is None:
            await self._authorize_key_id(envelope, tenant)

        key = _dec_key(_scope(tenant), envelope)
        cipher = await self._fill_dek(key, envelope, aead, fence=fence)

        if cipher is None:
            # A revoke landed while the key check or the KMS call was out: authorize and
            # unwrap once more, against the directory and the KMS as they now are.
            fence = self._fence
            await self._authorize_key_id(envelope, tenant)
            cipher = await self._fill_dek(key, envelope, aead, fence=fence)

        if cipher is None:
            raise _revoked()

        return cipher

    # ....................... #

    async def _fill_dek(
        self,
        key: _DecKey,
        envelope: ParsedEnvelope | EncryptedEnvelope,
        aead: Aead,
        *,
        fence: int,
    ) -> KeyedAead | None:
        """The data key cached under *key*, bound into *aead* (the AEAD of the envelope's
        suite) on a miss; ``None`` if a revoke fenced it.

        *fence* is read before the caller checked the envelope's key id, so a revoke since
        then, by the time the fill holds its stripe or during the KMS call, drops it. A hit
        before that was published by a fill checked after any revoke. A :meth:`purge` while
        the KMS call is out leaves the key serving this call only.
        """

        cached = self._cached_dek(key)

        if cached is not None:
            self._n_dec_hits += 1

            return cached

        async with self._lock_for(envelope.key_id):
            # A revoke while this call waited for the stripe: check the key id again first.
            if fence != self._fence:
                self._n_fenced += 1
                return None

            cached = self._cached_dek(key)

            if cached is not None:
                self._n_dec_hits += 1

                return cached

            generation = self._generation

            try:
                dek = await self.kms.unwrap_data_key(
                    wrapped=envelope.wrapped_dek,
                    key_ref=KeyRef(key_id=envelope.key_id, version=envelope.key_version),
                )

            except Exception:
                if fence == self._fence:
                    raise

                self._n_fenced += 1
                return None  # a revoke during the call: check and unwrap once more

            # count only an actual KMS round-trip, not a failed one
            self._n_unwrapped += 1

            if fence != self._fence:
                self._n_fenced += 1
                return None

            cipher = bind_aead(aead, dek)

            if generation != self._generation:
                self._n_fenced += 1
                return cipher

            self._store_dek(key, cipher)

            return cipher

    # ....................... #

    async def _authorize_key_id(
        self,
        envelope: ParsedEnvelope | EncryptedEnvelope,
        tenant: TenantIdentity | None,
    ) -> None:
        """Fail closed before a KMS unwrap if the envelope names a key the scope lacks.

        The envelope's ``key_id`` is attacker-influenced (it comes from stored/received
        bytes), and :meth:`_unwrap` would otherwise ask the backend to unwrap under it —
        letting a caller in one tenant drive a KMS unwrap under another tenant's key
        (a cross-tenant confused-deputy / amplification). The scope's own key is resolved
        first and a mismatch rejected, so no KMS call is made on an unauthorized key id.
        ``None`` is the deployment's scope: the key the directory resolves for no tenant.
        """

        await self._authorize_key_id_value(envelope.key_id, tenant)

    # ....................... #

    async def _previous_key_id(self, tenant: TenantIdentity | None) -> str | None:
        """*tenant*'s previous key id during a KEK-migration overlap, else ``None``.

        A directory that does not implement :class:`KeyDirectoryWithPrevious` has no
        overlap, so this is a no-op for the ordinary case.

        The answer is deliberately **not** cached here. It is the one input that decides
        how wide the key-id guard is open, and a stale copy is wrong in both directions:
        a remembered absence would keep rejecting the outgoing key's envelopes after an
        overlap is opened (stranding the migration), and a remembered presence would keep
        *accepting* them after it is dropped (leaving the guard widened past the point the
        operator closed it). Only the directory knows whether its answer can change, so it
        is the directory's business to memoize — see
        :class:`~forze_kms.yc.adapters.YcKmsKeyDirectory`, whose lookup is an API call and
        whose configuration is frozen, making the memo safe there.

        The lookup is confined to the path that does not match the tenant's current key,
        which in steady state is only the rejection path (already about to raise).
        """

        directory = self.directory

        if not isinstance(directory, KeyDirectoryWithPrevious):
            return None

        previous = await directory.resolve_previous(tenant)

        return None if previous is None else previous.key_id

    # ....................... #

    async def _authorize_key_id_value(
        self,
        key_id: str,
        tenant: TenantIdentity | None,
    ) -> None:
        """The key-id/scope confused-deputy check over a bare key id (envelope or stream).

        *tenant*'s current or previous key; for ``None``, the deployment's — the key the
        directory resolves for no tenant, or its previous one.
        """

        # Prefer the scope's cached key reference (seeded by encrypt / a prior authorize,
        # fresh within the decrypt-side TTL) so a batch pre-pass does not re-hit the
        # directory per envelope; resolve on a miss.
        expected = self._known_key_ref(_scope(tenant))

        if expected is None:
            expected = await self._resolve_key_ref(tenant)

        if key_id == expected.key_id:
            return

        # A KEK migration opens a read overlap: the scope's *previous* key stays
        # readable so a sweep can re-encrypt onto the current one. Writes never use it.
        if key_id == await self._previous_key_id(tenant):
            return

        # Read the current key once more before refusing: a cached answer can be out of
        # date, and the directory can move a key to current between the two reads above.
        # Only a key the directory names as current or previous is ever accepted.
        if key_id == (await self._resolve_key_ref(tenant)).key_id:
            return

        raise _unauthorized()


# ....................... #

_LIVE: Final[weakref.WeakSet[Keyring]] = weakref.WeakSet()
"""Every keyring alive in this process, for the fork hook."""


def _revoke_in_child() -> None:
    for keyring in list(_LIVE):
        keyring._after_fork()


# One hook for every keyring, since a fork hook cannot be unregistered: a forked child
# starts with nothing cached, every stream it inherited stops at its next chunk, and no
# fill-lock stripe is left held by a task that does not exist there. Platforms without
# ``fork`` (Windows) have no such hook, and a spawned process starts empty anyway.
if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_revoke_in_child)
