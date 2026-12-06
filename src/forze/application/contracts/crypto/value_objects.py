"""Crypto contract value objects: key references, key identities, data keys and their budget."""

from contextvars import ContextVar
from datetime import timedelta
from typing import Final, final

import attrs

from forze.base.crypto import CryptoPurpose
from forze.base.exceptions import exc

# ----------------------- #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class KeyRef:
    """Logical reference to a key-encryption key (CMK) in a key manager.

    Backends interpret :attr:`key_id` per their own rules (a KMS key ARN, a Vault
    transit key name, an alias, …). A deployment that mints one key per tenant
    resolves the tenant to a distinct :class:`KeyRef`; a single-key deployment
    uses the same reference for everyone (the degenerate, single-tenant case).
    """

    key_id: str
    """Opaque key-encryption-key identifier."""

    version: str | None = None
    """Optional key version. ``None`` asks the backend for its current version on
    encrypt; on decrypt it is taken from the stored envelope."""


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class KeyIdentity:
    """The resolved, immutable name of one key version. Carries no key material.

    :class:`KeyRef` stays the reference a caller asks for, aliases included; a
    ``KeyIdentity`` is what resolving it yields, and what a persisted record, a cache key or
    an authorization check names. An alias or "current" is resolved for issuance only and is
    never persisted.

    It names the key :attr:`key_id` names: a keyring's key-encryption key has purpose
    ``key_wrap`` and the provider's wrapping algorithm or ``None``, never the data keys'
    AEAD, which is a suite.
    """

    provider: str
    """Backend namespace, such as ``aws-kms:<region>``, ``vault:<mount>`` or
    ``local:<fingerprint>``."""

    key_id: str
    """Opaque provider id, or a content address for a key forze holds itself."""

    version: str | None
    """Immutable version. ``None`` only where the provider's ciphertext names its own
    version."""

    algorithm: str | None
    """This key's own algorithm, in the lowercase primitive vocabulary suites use
    (``aes-256-gcm``, ``ml-dsa-65``). ``None`` when the backend does not say."""

    purpose: CryptoPurpose
    """What the key is for. A key of one purpose is never used for another."""

    scope: str | None
    """Tenant id or trust-domain name; ``None`` for a deployment-wide key."""


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class DataKey:
    """A freshly generated data-encryption key in both plaintext and wrapped form.

    The plaintext key seals the payload locally and is then discarded; the
    wrapped key is stored in the envelope and can only be unwrapped by the key
    manager. This is the heart of envelope encryption — the key-encryption key
    never leaves the backend.
    """

    plaintext: bytes = attrs.field(repr=False)
    """Raw data-encryption key. Never logged or persisted (``repr`` suppressed)."""

    wrapped: bytes
    """Data-encryption key encrypted under the key-encryption key, safe to store."""

    key_id: str
    """Identifier of the key-encryption key that wrapped :attr:`plaintext`."""

    key_version: str | None = None
    """Version of the key-encryption key, when the backend exposes one."""


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class DataKeyBudget:
    """How far a keyring may use one data key, sealing and opening bounded apart.

    The defaults are a keyring's own: ``2**20`` seals per active data key, no byte bound, no
    TTL on either path and no chunk bound on a stream. A use, byte or TTL bound retires a key
    rather than refuse a seal, which takes a fresh data key from the key backend instead; only
    a single value longer than the byte bound, and a stream's chunk past its bound, are
    refused. A short :attr:`decrypt_ttl` beside a long :attr:`encrypt_ttl` keeps unwrapped
    keys briefly while one active key seals many values.

    Each count is an ``int`` of at least one (not a ``bool``) and each TTL a positive
    ``timedelta``; anything else is refused with ``core.crypto.bad_data_key_budget``.
    """

    encrypt_max_uses: int = 1 << 20
    """Seals per active data key. A key is retired before the seal that would pass it."""

    encrypt_max_bytes: int | None = None
    """Plaintext bytes sealed per active data key, ``None`` for no bound. A key is retired
    before the seal that would pass it, and a single value longer than the bound is refused
    with ``core.crypto.value_over_budget``. Streams take a fresh key each and are not
    counted here."""

    stream_max_chunks: int | None = None
    """Chunks sealed under one stream's data key, ``None`` for no bound. A stream that reaches
    one more is refused at that chunk with ``core.crypto.value_over_budget``, after the
    chunks before it were written."""

    encrypt_ttl: timedelta | None = None
    """Lifetime of a cached active data key. ``None`` keeps it until its uses run out, it is
    evicted, or the keyring is purged or revoked."""

    decrypt_ttl: timedelta | None = None
    """Lifetime of an unwrapped data key, the copy a seal keeps for reading its own write back
    included, and of a scope's resolved key reference. ``None`` keeps them until eviction or a
    purge or revocation."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        for name, bound in (
            ("encrypt_max_uses", self.encrypt_max_uses),
            ("encrypt_max_bytes", self.encrypt_max_bytes),
            ("stream_max_chunks", self.stream_max_chunks),
        ):
            if bound is None and name != "encrypt_max_uses":
                continue

            # A float would bound at its ceiling and NaN at nothing; ``bool`` is an ``int``.
            if isinstance(bound, bool) or not isinstance(bound, int):
                raise exc.configuration(
                    f"DataKeyBudget {name} must be an int, got {bound!r}",
                    code="core.crypto.bad_data_key_budget",
                )

            if bound < 1:
                raise exc.configuration(
                    f"DataKeyBudget {name} must be at least 1, got {bound}",
                    code="core.crypto.bad_data_key_budget",
                )

        for name, ttl in (("encrypt_ttl", self.encrypt_ttl), ("decrypt_ttl", self.decrypt_ttl)):
            if ttl is not None and not isinstance(ttl, timedelta):
                raise exc.configuration(
                    f"DataKeyBudget {name} must be a timedelta, got {ttl!r}",
                    code="core.crypto.bad_data_key_budget",
                )

            if ttl is None or ttl > timedelta(0):
                continue

            if not _ZERO_TTL_ALLOWED.get():  # set only by _expiring_at_once, which passes zero
                raise exc.configuration(
                    f"DataKeyBudget {name} must be above zero, got {ttl}",
                    code="core.crypto.bad_data_key_budget",
                )


_ZERO_TTL_ALLOWED: Final[ContextVar[bool]] = ContextVar("_ZERO_TTL_ALLOWED", default=False)
"""Set only while :func:`_expiring_at_once` builds its budget."""


def _expiring_at_once(encrypt_max_uses: int) -> DataKeyBudget:
    """A budget whose data keys expire the moment they are cached, sealing and opening alike.

    What a keyring's ``dek_ttl_seconds`` at or under zero has always meant, and the only budget
    with a zero TTL: :class:`DataKeyBudget` refuses one.
    """

    allowed = _ZERO_TTL_ALLOWED.set(True)

    try:
        return DataKeyBudget(
            encrypt_max_uses=encrypt_max_uses,
            encrypt_ttl=timedelta(0),
            decrypt_ttl=timedelta(0),
        )

    finally:
        _ZERO_TTL_ALLOWED.reset(allowed)


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class CryptoKeyringStats:
    """Cumulative, monotonic counters describing a keyring's KMS + cache activity.

    A snapshot taken by :meth:`forze.application.integrations.crypto.Keyring.stats`,
    sampled by the OpenTelemetry observable instruments in ``instrument_crypto``.
    Hit *ratios* are intentionally not precomputed — exporting hits and misses as
    separate counters lets a dashboard aggregate them correctly across processes.
    """

    data_keys_generated: int
    """KMS ``generate_data_key`` calls — encrypt-path cache misses (DEK wraps)."""

    data_keys_unwrapped: int
    """KMS ``unwrap_data_key`` calls — decrypt-path cache misses (DEK unwraps)."""

    encrypt_cache_hits: int
    """Active data keys reused without a KMS call (encrypt path)."""

    decrypt_cache_hits: int
    """Unwrapped data keys reused without a KMS call (decrypt path)."""

    cold_misses: int
    """Synchronous (en|de)crypts that found the cache cold and raised
    ``cipher_not_warm`` — a missing async pre-pass. Healthy deployments sit at ~0."""

    budget_rotations: int = 0
    """Active data keys retired by a bound of their :class:`DataKeyBudget` (their uses, bytes
    or TTL) and replaced."""

    fenced_fills: int = 0
    """Fills kept out of the cache because a purge or revocation ran while their KMS call
    was out."""

    unscoped_decrypts: int = 0
    """Decrypts that named no scope (``decrypt_unscoped``), so no key id was authorized."""

    revocations: int = 0
    """Revocations of this keyring, a forked child's included."""
