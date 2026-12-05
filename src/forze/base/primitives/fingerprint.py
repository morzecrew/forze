"""Stable fingerprints for deduplicating pooled resources."""

import binascii
import hashlib
from collections.abc import Iterable, Sequence
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any, cast
from urllib.parse import parse_qs, urlparse
from uuid import UUID

import orjson
from pydantic import SecretStr

from forze.base.exceptions import exc

# ----------------------- #

_POOL_DEDUP_DOMAIN = b"forze.pool-dedup.v1"

# scrypt cost parameters for secret dedup tags — intentionally minimal. These tags are
# in-memory LRU pool-dedup keys: never persisted, never transmitted, so the offline
# brute-force threat that warrants a high work factor does not apply. scrypt (a
# recognized one-way KDF) is used only so secret material never reaches a fast hash.
# Do NOT reuse these parameters for credential storage.
_SECRET_DEDUP_SCRYPT_N = 2
_SECRET_DEDUP_SCRYPT_R = 8
_SECRET_DEDUP_SCRYPT_P = 1

# ....................... #


def _canonical(value: Any) -> Any:
    """Render what orjson cannot, without letting iteration order or a repr decide the bytes.

    orjson cannot serialize a ``set``, so a bare ``default=str`` would hash ``str(some_set)`` —
    **iteration order, and string hashing is seeded per process.** The same payload would then
    fingerprint differently in the next interpreter, which is undetectable in any test that
    hashes it once and fatal for every caller here, since a fingerprint exists precisely to be
    compared across processes (an idempotency key retried against another replica, a cursor
    minted on one node and read on another).

    Sets are therefore sorted — **by each element's canonical bytes, not its repr.** A repr key
    reintroduces the very bug it is meant to close one level down: ``str`` of a *nested*
    frozenset also renders in hash order, so the outer sort would itself be seed-dependent.
    Recursing through :func:`stable_json_bytes` means every set below this one is already sorted
    by the time it is compared. The order is canonical, not semantic (``"10"`` sorts before
    ``"9"``), which is all a fingerprint needs and all a set of mixed types can have.
    """

    if isinstance(value, frozenset | set):
        return sorted(cast("Iterable[Any]", value), key=stable_json_bytes)

    return str(value)


# ....................... #


def stable_json_bytes(payload: Any) -> bytes:
    """Return canonical, key-sorted UTF-8 JSON bytes for fingerprinting.

    Keys are sorted at every level (``OPT_SORT_KEYS``) and sets are sorted (see
    :func:`_canonical`), so the same payload yields the same bytes in any process. Values orjson
    cannot serialize natively otherwise fall back to ``str``.

    That fallback is the sharp edge: an object with no JSON form hashes as its ``repr``, and a
    plain object's repr carries a **memory address**, so it is stable within one process and
    different in the next. Hand this only payloads built from JSON primitives — render anything
    else yourself, and refuse what you cannot render, rather than letting ``str`` decide (the
    spec inventory's ``entry_shape`` and the operation registry's ``_operation_shape`` are the
    two worked examples).

    For cache/dedup fingerprints only — the exact byte layout is not a stable wire format across
    orjson versions/options (notably ``datetime`` is serialized natively, so a payload's bytes
    differ from a ``str``-coerced encoding).
    """

    try:
        return orjson.dumps(payload, option=orjson.OPT_SORT_KEYS, default=_canonical)

    # orjson takes only an exact ``str`` as a key, so a payload keyed by a ``StrEnum`` (a spec or
    # member name) is refused though every key is a string. Such keys hash as their values; any
    # other key still raises, since an ``int`` would collide with its digits as a string.
    except orjson.JSONEncodeError:
        return orjson.dumps(_str_keys(payload), option=orjson.OPT_SORT_KEYS, default=_canonical)


# ....................... #


def _str_keys(value: Any) -> Any:
    """*value* with each ``str``-subclass mapping key made a plain ``str``, at any depth.

    The key's text, not its ``str()``: a ``(str, Enum)`` member prints as ``Name.MEMBER``. Only
    the containers orjson renders natively are rebuilt; a ``tuple`` subclass such as a named
    tuple is left whole, to render through ``_canonical`` as it does under a plain key.
    """

    if isinstance(value, dict):
        return {
            str.__str__(key) if isinstance(key, str) else key: _str_keys(item)
            for key, item in value.items()  # pyright: ignore[reportUnknownVariableType]
        }

    if isinstance(value, list) or type(value) is tuple:  # pyright: ignore[reportUnknownArgumentType]
        return [_str_keys(item) for item in cast("Sequence[Any]", value)]

    return value


# ....................... #


def stable_payload_fingerprint(payload: Any, *, prefix: str = "sha256") -> str:
    """SHA-256 fingerprint of a payload's canonical JSON (for cache/dedup keys).

    Returns ``"{prefix}:{hexdigest}"`` (or the bare digest when ``prefix`` is
    empty). Uses :func:`stable_json_bytes` for deterministic, key-sorted input.
    """

    digest = hashlib.sha256(stable_json_bytes(payload)).hexdigest()

    return f"{prefix}:{digest}" if prefix else digest


# ....................... #


def stable_fingerprint(*parts: str | bytes) -> str:
    """Return a SHA-256 hex digest of normalized ``parts`` (for cache keys only)."""

    normalized: list[bytes] = []

    for part in parts:
        if isinstance(part, str):
            normalized.append(part.encode("utf-8"))

        else:
            normalized.append(part)

    return hashlib.sha256(b"\x1f".join(normalized)).hexdigest()


# ....................... #


def secret_dedup_fingerprint(value: str | SecretStr | None) -> str:
    """Return a deterministic one-way tag for secret material in LRU pool dedup.

    Uses ``scrypt`` with a fixed domain salt and minimal cost parameters: a recognized
    one-way KDF keeps secret material out of fast hashes, while the low work factor
    suits an in-memory dedup key (see the cost-parameter note above). Tags stay stable
    for the same secret. Returns ``""`` for ``None`` or empty values.
    """

    if value is None:
        return ""

    raw = value.get_secret_value() if isinstance(value, SecretStr) else value

    if not raw:
        return ""

    derived = hashlib.scrypt(
        raw.encode("utf-8"),
        salt=_POOL_DEDUP_DOMAIN,
        n=_SECRET_DEDUP_SCRYPT_N,
        r=_SECRET_DEDUP_SCRYPT_R,
        p=_SECRET_DEDUP_SCRYPT_P,
    )
    return binascii.hexlify(derived).decode("ascii")


# ....................... #


def combine_fingerprint(base: str, *secret_tags: str) -> str:
    """Append already-hashed secret dedup tags to *base* without re-hashing them.

    *base* is a :func:`stable_fingerprint` of non-secret fields; each tag comes from
    :func:`secret_dedup_fingerprint` (a one-way KDF digest). Joining the digests
    (instead of re-hashing) keeps the combined key unique while ensuring secret-derived
    data never passes through the fast cache hash again. Empty tags are ignored.
    """

    tags = [tag for tag in secret_tags if tag]

    return "\x1f".join((base, *tags)) if tags else base


# ....................... #


def build_routing_fingerprint(
    *,
    public: Sequence[str],
    secret: Sequence[str | SecretStr | None] = (),
) -> str:
    """Build an LRU pool dedup key from non-secret fields plus secret material.

    *public* fields are hashed together via :func:`stable_fingerprint`; each *secret*
    is reduced to a one-way tag via :func:`secret_dedup_fingerprint` and concatenated on
    via :func:`combine_fingerprint`, so secret material never reaches a fast hash. Routed
    clients should build ``credential_fingerprint`` with this rather than hand-assembling
    hashes: declaring every credential field the client captures at build time
    (including secrets) keeps rotation detection correct, since a changed secret then
    changes the key. Credentials the client re-reads dynamically (a token callback for
    an auto-rotating provider) belong **out** of the fingerprint — see the routed
    client base's rotation contract.
    """

    return combine_fingerprint(
        stable_fingerprint(*public),
        *(secret_dedup_fingerprint(item) for item in secret),
    )


# ....................... #


def gcp_credential_dedup_tag(
    *,
    service_file: str | None = None,
    service_account_json: str | None = None,
) -> str:
    """Return a dedup tag for GCP credential sources (never embeds raw JSON)."""

    if service_file is not None:
        return f"file:{service_file}"

    if service_account_json is not None:
        return f"inline:{secret_dedup_fingerprint(service_account_json)}"

    return "adc"


# ....................... #


def connection_string_fingerprint(dsn: str) -> str:
    """Fingerprint a connection URL/DSN for LRU dedup.

    Includes scheme, the full host list, path and username, plus one-way tags for the
    password and the sorted query parameters. Query parameters are tagged like the
    password because a DSN can carry a credential there (``password``, ``sslpassword``,
    a session token), and neither reaches a fast hash.

    The host list is taken from the raw netloc (after stripping any
    ``user:pass@`` userinfo) rather than ``parsed.hostname``/``parsed.port``:
    multi-host DSNs (Mongo replica sets, Redis Sentinel, AMQP clusters) carry a
    comma-separated ``host:port,host:port`` authority that ``parsed.port``
    cannot parse (it raises :class:`ValueError`) and that ``parsed.hostname``
    truncates to the first host (so distinct host sets would collide).
    """

    parsed = urlparse(dsn)
    query = parse_qs(parsed.query)
    # All query parameters (sslmode, options, …) are canonicalized here; no
    # need to also list any individually below. Tagged as a secret: any may be one.
    query_canonical = "&".join(f"{key}={query[key][0]}" for key in sorted(query))

    # Authority after any userinfo; ``rpartition`` matches how urllib splits the
    # host portion. Lowercased because hostnames are case-insensitive.
    hosts = parsed.netloc.rpartition("@")[2].lower()

    return build_routing_fingerprint(
        public=[
            parsed.scheme or "",
            hosts,
            parsed.path or "",
            parsed.username or "",
        ],
        secret=[parsed.password, query_canonical],
    )


# ....................... #

_ADVISORY_PART_ABSENT = b"\x00"
"""Tag for a part that is not there, so ``None`` and ``""`` are different keys."""

_ADVISORY_PART_PRESENT = b"\x01"
"""Tag for a part that carries a value."""


def _advisory_bytes(part: object) -> bytes:
    """*part* as bytes that are the same in every process and every release.

    A closed set of types, each with one spelling that cannot vary: ``repr`` and ``str`` are
    not stable enough to key a lock on. Two equal dictionaries with different insertion orders
    render differently, a container's ``repr`` carries its class name, and a float's shortest
    representation has changed between releases — any of which would give two writes for one
    logical owner two different locks, and let them run at once.

    A value outside the set is refused rather than guessed at. A key this cannot encode is a
    key whose two writers might not collide, which is the failure the declaration exists to
    remove.

    :raises CoreException: ``configuration`` naming the type; ``validation``
        (``lock_key_instant_out_of_range``) for an instant whose UTC spelling no ``datetime``
        holds.
    """

    match part:
        case bool():
            # Before `int`, which it subclasses: `True` and `1` are different owners.
            return b"\x01" if part else b"\x00"

        case int():
            return part.to_bytes((part.bit_length() + 8) // 8 + 1, "big", signed=True)

        case str():
            return part.encode("utf-8")

        case bytes():
            return part

        case UUID():
            return part.bytes

        case Decimal():
            # Normalised, so `1.0` and `1.00` are one owner rather than two — they compare
            # equal, and a store asked to serialize by one would not tell them apart.
            return format(part.normalize(), "f").encode("utf-8")

        case datetime():
            # The instant, in UTC: a store reads one back in its session's offset (Postgres's
            # `timestamptz`), not the one it was written in. Naive is UTC, as forze reads it.
            if part.utcoffset() is None:
                return part.replace(tzinfo=UTC).isoformat().encode("utf-8")

            try:
                return part.astimezone(UTC).isoformat().encode("utf-8")

            except OverflowError:
                raise exc.validation(
                    f"A lock key cannot be derived from an instant at offset {part:%:z}: in UTC "
                    "it falls outside the years 1 to 9999 a datetime can hold.",
                    code="lock_key_instant_out_of_range",
                    details={"offset": f"{part:%:z}"},
                ) from None

        case date():
            return part.isoformat().encode("utf-8")

    raise exc.configuration(
        f"A lock key cannot be derived from {type(part).__module__}.{type(part).__qualname__}: "
        "it has no rendering guaranteed to be identical in another process or another release, "
        "and two writers deriving different bytes for one owner would not contend at all. Key "
        "by a value the store itself compares — a string, an integer, a UUID, a decimal, a "
        "date or an instant.",
        details={"type": f"{type(part).__module__}.{type(part).__qualname__}"},
    )


def advisory_lock_key(*parts: object) -> int:
    """A stable 64-bit lock key for *parts*, equal in every process and every release.

    One exception across releases: a datetime keys on its UTC instant, where earlier releases
    kept its own offset, so a naive or non-UTC datetime key changed. A rolling deployment that
    crosses that change must drain the writers of such keys first, or old and new nodes will
    not contend.

    A digest rather than :func:`hash`, which is salted per interpreter: two workers deriving a
    key for the same owner would take *different* keys and serialize against nobody, which is
    the one deployment such a lock exists for. Salting is invisible inside a single process, so
    the property is pinned by comparing subprocesses rather than by reading the code.

    Not a database's own hashing function either — ``hashtext`` is undocumented and free to
    change between versions, and a key that shifts on upgrade means a rolling deployment where
    old and new nodes do not contend.

    Each part carries its **fully qualified type** and a canonical encoding of its value, both
    length-prefixed, so the encoding is injective: ``("ab", "c")`` and ``("a", "bc")`` differ,
    ``(None,)`` and ``("",)`` differ, ``(1,)`` and ``("1",)`` differ, and two same-named classes
    from different modules differ. A value :func:`_advisory_bytes` cannot encode is refused.

    :param parts: The key's components, in a fixed order the caller chooses.
    :returns: A signed 64-bit integer, which is the width a lock key is usually taken in.
    :raises CoreException: ``configuration`` when a part has no canonical encoding;
        ``validation`` (``lock_key_instant_out_of_range``) for an instant outside the UTC range.
    """

    digest = hashlib.blake2b(digest_size=8)

    for part in parts:
        if part is None:
            digest.update(_ADVISORY_PART_ABSENT)
            continue

        kind = f"{type(part).__module__}.{type(part).__qualname__}".encode()
        raw = _advisory_bytes(part)

        digest.update(_ADVISORY_PART_PRESENT)
        digest.update(len(kind).to_bytes(8, "big"))
        digest.update(kind)
        digest.update(len(raw).to_bytes(8, "big"))
        digest.update(raw)

    return int.from_bytes(digest.digest(), "big", signed=True)
