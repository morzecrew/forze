""":class:`~forze.application.contracts.crypto.KeyManagementPort` adapter over operator-provided master keys.

Self-hosted key management: random 32-byte data keys are wrapped under a master
key-encryption key with AES-256-GCM, the key identity bound as AAD. No cloud
SDK, no Vault, no network — the master keys are raw bytes the application
supplies (loading them from an env var, file mount, or secret manager is the
application's concern, exactly like ``deterministic_root`` on
:class:`~forze.application.execution.CryptoDepsModule`).

**Threat model, honestly:** master keys live in process memory and in operator
configuration. There is no HSM, no non-exportability, no backend audit log or
access policy — compromise of the host or the configuration is compromise of
the keys. Suitable for self-hosted deployments where the operator controls the
host and accepts that boundary. Because the adapter implements the same port as
the cloud backends, moving to one later changes wiring only — envelopes wrapped
under a local master key still have to be re-encrypted under the new backend's
key (an overlap window plus a re-encryption sweep, the same procedure as any
key retirement).

Rotation works by holding **multiple** master keys, keyed by key id: envelopes
are self-describing (the keyring unwraps with the envelope's own ``key_id``),
so during an overlap the directory's ``key_ref`` points at the new key while
this adapter still unwraps envelopes sealed under the previous one. Wire it
with a keyring, e.g.::

    Keyring(
        kms=LocalKeyManagement({"k1": key_v1_bytes}),
        aead=AesGcmAead(),
        directory=StaticKeyDirectory(KeyRef(key_id="k1")),
    )

and rotate with an overlap — new writes seal under ``k2``, old envelopes stay
readable, a re-encryption sweep (or natural rewrites) drains ``k1``, then it
drops from both places::

    Keyring(
        kms=LocalKeyManagement({"k2": key_v2_bytes, "k1": key_v1_bytes}),
        aead=AesGcmAead(),
        directory=StaticKeyDirectory(
            KeyRef(key_id="k2"),
            previous_key_ref=KeyRef(key_id="k1"),
        ),
    )

**Wrap-count bound (why each wrap derives its own key):** AES-GCM with random
96-bit nonces is only safe for ~2^32 encryptions *under one key* (NIST SP
800-38D) — and DEKs are minted per stream, per TTL expiry, per tenant, and on
cache eviction, so a busy fleet under a single long-lived master key could
plausibly approach that ceiling, where a nonce collision is catastrophic.
Every wrap therefore seals under a one-shot subkey — HKDF-SHA256 of the master
key with a fresh random 256-bit salt stored in the envelope
(``0x02 || salt || nonce || ciphertext``) — so no key ever performs a second
GCM encryption and the ceiling never accrues against the master key. There is
consequently **no volume-driven rotation cadence**: rotate master keys on
policy and on suspicion of compromise (the multi-key overlap below), not on a
wrap counter. Envelopes sealed by earlier builds (``nonce || ciphertext``
directly under the master key) are still opened; new wraps always use the
salted form.

The wrap is pure in-process computation, so the adapter also implements
:class:`~forze.application.contracts.crypto.SyncKeyManagementPort` — the
documented legitimate case for that opt-in: a keyring over this backend fills
its data-key cache inline and the synchronous field path never dies cold.

In a fleet every replica must hold the same key map. Each instance logs its key
ids and a one-way :attr:`~LocalKeyManagement.fingerprint` at construction —
compare that value across replicas to spot key-map drift before it surfaces as
unwrap errors.

To keep the master keys off the disk, seal them under an operator passphrase with
:class:`~forze_kms.local.PassphraseKeyFile` and wire
:class:`LockableKeyManagement`: the app starts locked and the keys exist only in
memory, between an unlock and the next lock.
"""

import hashlib
import inspect
import weakref
from collections.abc import Callable, Mapping
from types import MappingProxyType
from typing import final

import attrs
from cryptography.hazmat.primitives.hashes import SHA256
from cryptography.hazmat.primitives.kdf.hkdf import HKDF

from forze.application.contracts.crypto import (
    AesGcmAead,
    CryptoEvidence,
    CryptoPurpose,
    DataKey,
    KeyCustody,
    KeyManagementDepKey,
    KeyRef,
    SuiteId,
)
from forze.base.exceptions import CoreException, exc
from forze.base.logging import get_logger
from forze.base.primitives import secure_random_bytes

# ----------------------- #

logger = get_logger("forze_kms.local")

# ....................... #

_NONCE_SIZE = 12
_DEK_SIZE = 32
_MASTER_KEY_SIZE = 32
_TAG_SIZE = 16
_AAD_PREFIX = "forze-local-kms"

_FINGERPRINT_DOMAIN = b"forze-local-kms-fingerprint-v1"
_KEY_DIGEST_DOMAIN = b"forze-local-kms-key-digest-v1|"

# Per-wrap subkey derivation (the v2 envelope): each wrap seals under
# HKDF-SHA256(master, salt) with a fresh random 256-bit salt, so the master key
# itself never performs two GCM encryptions — the NIST ~2^32 random-nonce wrap
# bound applies per *derived* key (which seals exactly once), not per master key.
_WRAP_VERSION_V2 = 0x02
_WRAP_SALT_SIZE = 32
_WRAP_SUBKEY_INFO = b"forze-local-kms-wrap-subkey-v2"

_WRAPPED_SIZE_V1 = _NONCE_SIZE + _DEK_SIZE + _TAG_SIZE
"""The pre-salt envelope: ``nonce || ciphertext`` sealed directly under the master key.
Still opened (read-only) so envelopes sealed by earlier builds stay readable."""

_WRAPPED_SIZE_V2 = 1 + _WRAP_SALT_SIZE + _NONCE_SIZE + _DEK_SIZE + _TAG_SIZE
"""The current envelope: ``0x02 || salt || nonce || ciphertext``."""


# ....................... #


def _copy_keys(keys: Mapping[str, bytes | bytearray]) -> Mapping[str, bytes | bytearray]:
    return MappingProxyType(dict(keys))


def _crypto_evidence() -> tuple[CryptoEvidence, ...]:
    # Read from what this module always does, so a locked adapter reports the same.
    return (
        CryptoEvidence(
            component=f"{KeyManagementDepKey.name}.local",
            purpose=CryptoPurpose.KEY_WRAP,
            implementation="forze_kms.local",
            configured_suite=SuiteId("kms/local-v2"),
            custody=KeyCustody.SOFTWARE,
            parameters={"key": _DEK_SIZE},
        ),
    )


# ....................... #


@final
@attrs.define(slots=True, frozen=True)
class LocalKeyManagement:
    """Wrap/unwrap data keys under local master keys (AES-256-GCM), by key id."""

    keys: Mapping[str, bytes | bytearray] = attrs.field(repr=False, converter=_copy_keys)
    """Key id → raw 32-byte key-encryption key; never logged (``repr`` suppressed).
    Detached into a read-only view at construction, so neither mutating the source
    mapping nor writing through this attribute can change the validated key set.
    A ``bytearray`` value is held as given, not copied, so its owner can overwrite it
    once the adapter is dropped — :meth:`LockableKeyManagement.lock` does.

    Holds the active key and, during a rotation overlap, the previous one(s) —
    which key seals a new envelope is decided by the directory-resolved
    ``KeyRef``, which key opens a stored envelope by the envelope's own id.
    """

    _aead: AesGcmAead = attrs.field(factory=AesGcmAead, init=False, repr=False)

    # ....................... #

    def __attrs_post_init__(self) -> None:
        if not self.keys:
            raise exc.configuration(
                "Local KMS requires at least one master key",
                code="core.crypto.master_key_invalid",
            )

        for key_id, key in self.keys.items():
            if len(key) != _MASTER_KEY_SIZE:
                raise exc.configuration(
                    f"Local KMS master key {key_id!r} must be {_MASTER_KEY_SIZE} bytes, "
                    f"got {len(key)}",
                    code="core.crypto.master_key_invalid",
                    details={"key_id": key_id, "length": len(key)},
                )

        logger.info(
            "Local KMS configured with %d master key(s) %s, fingerprint %s",
            len(self.keys),
            sorted(self.keys),
            self.fingerprint,
        )

    # ....................... #

    @property
    def fingerprint(self) -> str:
        """One-way digest of the key map, for comparing replicas — never a secret itself.

        Stable across processes and insertion order: SHA-256 over the sorted key ids,
        each paired with a domain-separated digest of its key bytes. Two replicas agree
        exactly when they hold the same ids *and* the same material, so grouping a fleet
        by this value (a startup log line, a metric attribute) turns key-map drift into
        a visible diff — including the confusing skew where one node holds *different
        bytes under the same id* (whose only runtime symptom is a generic AEAD
        authentication failure).

        A plain hash is sound here because master keys are required to be CSPRNG-random
        32-byte material: at 256 bits of entropy no preimage search is feasible, so the
        digest reveals nothing. (A guessable key would be compromised with or without a
        fingerprint — the key itself is the search target then.)
        """

        digest = hashlib.sha256(_FINGERPRINT_DOMAIN)

        for key_id in sorted(self.keys):
            encoded = key_id.encode()
            digest.update(len(encoded).to_bytes(4, "big"))
            digest.update(encoded)
            digest.update(hashlib.sha256(_KEY_DIGEST_DOMAIN + self.keys[key_id]).digest())

        return digest.hexdigest()

    # ....................... #

    def crypto_evidence(self) -> tuple[CryptoEvidence, ...]:
        """The wrap format and custody: ``kms/local-v2``, keys held in this process, 32-byte
        data keys."""

        return _crypto_evidence()

    # ....................... #

    def _master_key(self, key_ref: KeyRef) -> bytes | bytearray:
        key = self.keys.get(key_ref.key_id)

        if key is None:
            raise exc.not_found(
                f"Unknown local KMS key id {key_ref.key_id!r}; a rotated-away key "
                "must stay configured until every envelope sealed under it is "
                "re-encrypted",
                code="core.crypto.master_key_unknown",
            )

        return key

    # ....................... #

    @staticmethod
    def _aad(key_ref: KeyRef) -> bytes:
        return f"{_AAD_PREFIX}|{key_ref.key_id}|{key_ref.version or 'v1'}".encode()

    # ....................... #

    @staticmethod
    def _wrap_subkey(master: bytes | bytearray, salt: bytes) -> bytes:
        """The per-wrap AES key: HKDF-SHA256 of the master key under a fresh salt.

        Each envelope's salt is CSPRNG-random and stored alongside it, so every
        wrap encrypts under a distinct derived key. That removes the master key's
        GCM random-nonce wrap-count ceiling: a nonce collision only matters under
        the *same* key, and a derived key seals exactly one envelope.
        """

        return HKDF(
            algorithm=SHA256(),
            length=_MASTER_KEY_SIZE,
            salt=salt,
            info=_WRAP_SUBKEY_INFO,
        ).derive(master)

    # ....................... #

    def generate_data_key_sync(self, key_ref: KeyRef) -> DataKey:
        plaintext = secure_random_bytes(_DEK_SIZE)
        salt = secure_random_bytes(_WRAP_SALT_SIZE)
        nonce, ciphertext = self._aead.seal(
            key=self._wrap_subkey(self._master_key(key_ref), salt),
            plaintext=plaintext,
            aad=self._aad(key_ref),
        )

        return DataKey(
            plaintext=plaintext,
            wrapped=bytes([_WRAP_VERSION_V2]) + salt + nonce + ciphertext,
            key_id=key_ref.key_id,
            key_version=key_ref.version or "v1",
        )

    # ....................... #

    def unwrap_data_key_sync(self, *, wrapped: bytes, key_ref: KeyRef) -> bytes:
        # The one legacy shape: ``nonce || ciphertext`` sealed directly under the
        # master key, always exactly 60 bytes (12 + 32 + 16) — disjoint from the
        # 93-byte v2 envelope, so the dispatch is unambiguous.
        if len(wrapped) == _WRAPPED_SIZE_V1:
            return self._aead.open(
                key=bytes(self._master_key(key_ref)),
                nonce=wrapped[:_NONCE_SIZE],
                ciphertext=wrapped[_NONCE_SIZE:],
                aad=self._aad(key_ref),
            )

        if len(wrapped) != _WRAPPED_SIZE_V2 or wrapped[0] != _WRAP_VERSION_V2:
            raise exc.validation(
                "Wrapped data key is not a recognized local KMS envelope",
                code="core.crypto.wrapped_key_invalid",
                details={"length": len(wrapped)},
            )

        salt = wrapped[1 : 1 + _WRAP_SALT_SIZE]
        nonce = wrapped[1 + _WRAP_SALT_SIZE : 1 + _WRAP_SALT_SIZE + _NONCE_SIZE]
        ciphertext = wrapped[1 + _WRAP_SALT_SIZE + _NONCE_SIZE :]

        return self._aead.open(
            key=self._wrap_subkey(self._master_key(key_ref), salt),
            nonce=nonce,
            ciphertext=ciphertext,
            aad=self._aad(key_ref),
        )

    # ....................... #

    async def generate_data_key(self, key_ref: KeyRef) -> DataKey:
        return self.generate_data_key_sync(key_ref)

    # ....................... #

    async def unwrap_data_key(self, *, wrapped: bytes, key_ref: KeyRef) -> bytes:
        return self.unwrap_data_key_sync(wrapped=wrapped, key_ref=key_ref)


# ....................... #


def _locked() -> CoreException:
    return exc.unavailable(
        "Encryption keys are locked; unlock them to continue",
        code="core.crypto.locked",
    )


# ....................... #


@final
@attrs.define(slots=True, eq=False)
class LockableKeyManagement:
    """:class:`LocalKeyManagement` that starts locked and can be unlocked and locked again.

    Deps are wired at boot, before an operator can type a passphrase, so this is what
    ``CryptoDepsModule(kms=...)`` gets: an adapter with no keys yet. Until
    :meth:`unlock`, and again after :meth:`lock`, every call raises ``unavailable``
    with code ``core.crypto.locked``, which the FastAPI edge renders as 503 — a frontend
    can show its unlock screen on it. :meth:`health` answers ``("locked", False)``
    meanwhile, so naming this adapter's dep key in a readiness probe reports the
    process not ready instead of letting requests fail.

    A wrapper rather than a state on :class:`LocalKeyManagement`, which stays frozen and
    always holds keys: unlocking builds one, so the key-size checks, the wrap format and
    the fingerprint log line are that class's.

    Keys in memory are best effort: :meth:`lock` overwrites the ``bytearray`` it holds,
    but copies made on the way in (a decrypted key file, a passphrase string, bytes
    handed to it) are immutable and linger until the allocator reuses them. Where that
    matters, lock by restarting the process. Call :meth:`unlock` and :meth:`lock` on the
    event loop, where the keyring calls this adapter, so neither lands mid-wrap.
    """

    _local: LocalKeyManagement | None = attrs.field(default=None, init=False, repr=False)
    _held: list[bytearray] = attrs.field(factory=list, init=False, repr=False)
    _on_lock: list[Callable[[], Callable[[], None] | None]] = attrs.field(
        factory=list, init=False, repr=False
    )
    """Lock callbacks, each behind a getter that answers ``None`` once its keyring is gone."""

    # ....................... #

    @property
    def locked(self) -> bool:
        """Whether no keys are installed, so every call refuses."""

        return self._local is None

    # ....................... #

    def crypto_evidence(self) -> tuple[CryptoEvidence, ...]:
        """As :meth:`LocalKeyManagement.crypto_evidence`, locked or not."""

        return _crypto_evidence()

    # ....................... #

    def unlock(self, master_keys: Mapping[str, bytes | bytearray]) -> None:
        """Install *master_keys*, replacing (and locking away) any installed before.

        A ``bytearray`` value is taken over as it is — :meth:`lock` overwrites it — and
        any other value is copied into one, as is a buffer already installed (it is
        about to be overwritten). Typically the map
        :meth:`~forze_kms.local.PassphraseKeyFile.unlock` returns.

        :param master_keys: Key id → raw 32-byte master key, as for
            :class:`LocalKeyManagement`.
        :raises CoreException: ``configuration`` (``core.crypto.master_key_invalid``) —
            the map is empty or a key is not 32 bytes; nothing changes then.
        """

        held = {
            key_id: (
                key
                if isinstance(key, bytearray) and all(key is not mine for mine in self._held)
                else bytearray(key)
            )
            for key_id, key in master_keys.items()
        }
        local = LocalKeyManagement(held)  # validates (and logs) before anything is replaced

        self._drop()
        self._local = local
        self._held = list(held.values())

    # ....................... #

    def lock(self) -> None:
        """Drop the keys, overwrite the buffers holding them, and purge keyring caches.

        Every keyring built over this adapter registered its purge through
        :meth:`on_lock`, so no data key it unwrapped survives the call. A no-op when
        already locked, apart from re-running the purges.
        """

        if self._drop():
            logger.info("Local KMS locked")

    # ....................... #

    def _drop(self) -> bool:
        """Drop and overwrite the installed keys, purge, and say whether any were installed."""

        was_unlocked = self._local is not None
        self._local = None

        for key in self._held:
            key[:] = bytes(len(key))

        self._held = []

        live: list[Callable[[], Callable[[], None] | None]] = []
        failures: list[Exception] = []

        for ref in self._on_lock:
            if (purge := ref()) is None:
                continue

            live.append(ref)

            # One failing purge must not leave the keyrings after it holding data keys.
            try:
                purge()

            except Exception as e:
                failures.append(e)

        self._on_lock = live

        for extra in failures[1:]:
            logger.error("Another lock callback failed as well: %r", extra)

        if failures:
            raise failures[0]

        return was_unlocked

    # ....................... #

    def on_lock(self, callback: Callable[[], None]) -> None:
        """Run *callback* on every :meth:`lock`, after the keys are dropped.

        A bound method, such as a keyring's ``purge``, is held weakly, so a keyring dropped
        elsewhere (a rebuilt deps registry, an evicted tenant client) is not kept alive by
        this adapter; its callback is skipped and forgotten.

        :param callback: Takes no arguments; a keyring passes its ``purge``.
        """

        self._on_lock.append(
            weakref.WeakMethod(callback) if inspect.ismethod(callback) else lambda: callback
        )

    # ....................... #

    async def health(self) -> tuple[str, bool]:
        """``("locked", False)`` until unlocked, then ``("unlocked", True)``.

        The readiness probe's client signature: name ``KeyManagementDepKey`` in
        ``attach_readiness_route(probes=...)`` to report a locked process not ready.
        """

        return ("locked", False) if self._local is None else ("unlocked", True)

    # ....................... #

    def _unlocked(self) -> LocalKeyManagement:
        local = self._local

        if local is None:
            raise _locked()

        return local

    # ....................... #

    def generate_data_key_sync(self, key_ref: KeyRef) -> DataKey:
        return self._unlocked().generate_data_key_sync(key_ref)

    # ....................... #

    def unwrap_data_key_sync(self, *, wrapped: bytes, key_ref: KeyRef) -> bytes:
        return self._unlocked().unwrap_data_key_sync(wrapped=wrapped, key_ref=key_ref)

    # ....................... #

    async def generate_data_key(self, key_ref: KeyRef) -> DataKey:
        return self.generate_data_key_sync(key_ref)

    # ....................... #

    async def unwrap_data_key(self, *, wrapped: bytes, key_ref: KeyRef) -> bytes:
        return self.unwrap_data_key_sync(wrapped=wrapped, key_ref=key_ref)
