"""Keys sealed under an operator passphrase, in one small file: master keys or private keys.

The file keeps :class:`~forze_kms.local.LocalKeyManagement`'s master keys off the disk in
the clear, so a copied disk, a snapshot at rest or a backup holds ciphertext only. The
layout, big-endian::

    magic "FZKF" | version 1 | kdf 1 (Argon2id) | iterations u32 | lanes u32 |
    memory KiB u32 | salt 16 | nonce 12 | AES-256-GCM(KEK, key map) with tag

The KEK is Argon2id of the passphrase (UTF-8 after NFC normalization, so the same
passphrase typed on two systems derives the same key) under the file's salt and
parameters, derived once per operation and never stored. Everything before the ciphertext is the AEAD's associated
data, so an edited header fails like a wrong passphrase does. The parameters are also
checked against a floor before deriving, so an edited file cannot make the KDF cheaper,
and against a ceiling, so it cannot make unlocking allocate without bound. The key map
plaintext is ``id length u8 | id | 32-byte key``, repeated.

Version 2 (:class:`PrivateKeyFile`) holds private keys of one purpose, apart from any
master-key file, with the same KDF, floor, ceiling, size cap, file checks and atomic
replacement::

    magic "FZKF" | version 2 | purpose u8 (1 signature, 2 kem) | kdf 1 (Argon2id) |
    iterations u32 | lanes u32 | memory KiB u32 | salt 16 | nonce 12 |
    AES-256-GCM(KEK, entries) with tag

Each entry is four fields, each ``length u8 | bytes``: the suite id, the key id, the version
and the seed. A version 1 reader refuses a version 2 file by its version byte, and a version
2 reader refuses a file of another purpose; the purpose is in the associated data, so it
cannot be edited without failing the open.

Unlocking takes a few tenths of a second and 256 MiB at the default parameters, on
purpose: run it off the event loop (``run_cpu``) and rate-limit whatever accepts the
passphrase.
"""

import os
import stat
import struct
import tempfile
import unicodedata
from collections.abc import Callable, Iterable, Iterator, Mapping
from contextlib import contextmanager
from pathlib import Path
from types import MappingProxyType
from typing import Final, cast, final

import attrs
from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.kdf.argon2 import Argon2id

from forze.application.contracts.crypto.signing import signature_suite
from forze.base.crypto import SUITE_CATALOGUE, CryptoPurpose, SuiteId
from forze.base.crypto.mldsa import MlDsaParameterSet, MlDsaSigningKey
from forze.base.crypto.signatures import local_key_id
from forze.base.exceptions import CoreException, exc
from forze.base.primitives import secure_random_bytes

# ----------------------- #

_MAGIC: Final = b"FZKF"
_VERSION: Final = 1
_KDF_ARGON2ID: Final = 1

_HEADER: Final = struct.Struct(">4sBBIII16s12s")
"""magic, version, kdf id, iterations, lanes, memory KiB, salt, nonce."""

_PRIVATE_VERSION: Final = 2

_PRIVATE_HEADER: Final = struct.Struct(">4sBBBIII16s12s")
"""magic, version 2, purpose, kdf id, iterations, lanes, memory KiB, salt, nonce."""

_PURPOSE_CODES: Final[Mapping[CryptoPurpose, int]] = MappingProxyType(
    {CryptoPurpose.SIGNATURE: 1, CryptoPurpose.KEM: 2}
)
"""The purposes a version 2 file holds. Closed: any other is refused."""

_SALT_SIZE: Final = 16
_NONCE_SIZE: Final = 12
_TAG_SIZE: Final = 16
_KEY_SIZE: Final = 32
_MAX_KEY_ID_BYTES: Final = 255
_MAX_FILE_BYTES: Final = 64 * 1024

_FLOOR: tuple[int, int, int] = (3, 4, 64 * 1024)
"""Lowest accepted (iterations, lanes, memory KiB): the second recommended Argon2id set
(t=3, p=4, m=64 MiB). Enforced when reading a file and when configuring one."""

_CEILING: Final = (64, 64, 4 * 1024 * 1024)
"""Highest accepted (iterations, lanes, memory KiB), so a crafted header cannot make
unlocking allocate or spin without bound (4 GiB of memory at most)."""


# ....................... #


def _unlock_failed() -> CoreException:
    # One answer for every reason an intact-looking file does not open: a wrong
    # passphrase, an edited byte, a file that is not a key file at all.
    return exc.authentication(
        "The key file could not be unlocked: the passphrase is wrong, or the file is not "
        "an intact key file",
        code="core.crypto.unlock_failed",
    )


def _invalid_input(summary: str) -> CoreException:
    return exc.validation(summary, code="core.crypto.key_file_input_invalid")


def _exists(path: Path) -> CoreException:
    return exc.conflict(
        f"A key file already exists at {path}; refusing to overwrite the only copy of its "
        "master keys",
        code="core.crypto.key_file_exists",
    )


def _check_params(params: tuple[int, int, int]) -> None:
    if any(value < low for value, low in zip(params, _FLOOR, strict=True)) or any(
        value > high for value, high in zip(params, _CEILING, strict=True)
    ):
        raise exc.configuration(
            f"Key file KDF parameters (iterations, lanes, memory KiB) {params} are outside "
            f"the accepted range {_FLOOR} to {_CEILING}",
            code="core.crypto.key_file_kdf_out_of_bounds",
        )


def _normalized(passphrase: str) -> bytes:
    # The same passphrase typed on two systems can arrive composed or decomposed.
    return unicodedata.normalize("NFC", passphrase).encode()


def _refuse_unsafe(path: Path, info: os.stat_result) -> None:
    """Refuse anything but a regular file only this user can write.

    The contents are sealed, but whoever can replace the file can still destroy it or
    roll it back to an older copy, with an old passphrase or without a key added since:
    the premise checked here is that the file is this user's alone. The same rule the
    mock's state snapshot follows.
    """

    if not stat.S_ISREG(info.st_mode):
        reason = "is not a regular file"

    elif info.st_uid != os.geteuid():
        reason = f"belongs to uid {info.st_uid}, not to this process"

    elif stat.S_IMODE(info.st_mode) & (stat.S_IWGRP | stat.S_IWOTH):
        reason = f"is writable beyond its owner (mode 0o{stat.S_IMODE(info.st_mode):o})"

    else:
        return

    raise exc.configuration(
        f"Key file {path} {reason}; it must be a file only this user can write (`chmod 600`)",
        code="core.crypto.key_file_unsafe",
    )


def _encode_keys(keys: Mapping[str, bytearray]) -> bytearray:
    plaintext = bytearray()

    for key_id, key in keys.items():
        encoded = key_id.encode()
        plaintext.append(len(encoded))
        plaintext += encoded
        plaintext += key

    return plaintext


def _decode_keys(plaintext: bytes) -> dict[str, bytearray]:
    view = memoryview(plaintext)
    keys: dict[str, bytearray] = {}
    at = 0

    while at < len(view):
        end = at + 1 + view[at] + _KEY_SIZE

        if end > len(view):
            raise _unlock_failed()

        key_id = bytes(view[at + 1 : end - _KEY_SIZE]).decode()
        keys[key_id] = bytearray(view[end - _KEY_SIZE : end])
        at = end

    return keys  # never empty: the length check upstream leaves at least one entry byte


def _zero(buffer: bytearray) -> None:
    buffer[:] = bytes(len(buffer))


# ....................... #

SigningKey = MlDsaSigningKey | Ed25519PrivateKey
"""A private signing key held in process."""


def signing_key_from_seed(suite: str, seed: bytes | bytearray) -> tuple[SigningKey, bytes]:
    """The private key a seed of signature *suite* gives, and its raw public key.

    :param suite: ``fzsig1/ml-dsa-65``, ``fzsig1/ml-dsa-87`` or ``fzsig1/ed25519``.
    :param seed: The 32-byte seed.
    :returns: The private key and the raw public key.
    :raises CoreException: ``configuration`` (``core.crypto.policy_declaration``) for a suite
        that is not a catalogued signature suite; ``validation`` (``core.crypto.key_invalid``)
        for one this release does not sign with locally, or a seed of the wrong length.
    """

    primitive = signature_suite(suite).primitive

    if primitive == "ed25519":
        if len(seed) != int(SUITE_CATALOGUE[SuiteId(suite)].parameters["seed"]):
            raise exc.validation("An ed25519 seed is 32 bytes", code="core.crypto.key_invalid")

        key = Ed25519PrivateKey.from_private_bytes(bytes(seed))

        return key, key.public_key().public_bytes_raw()

    if primitive not in ("ml-dsa-65", "ml-dsa-87"):
        raise exc.validation(f"No local signing key for {suite!r}", code="core.crypto.key_invalid")

    signing = MlDsaSigningKey.from_seed(cast(MlDsaParameterSet, primitive), bytes(seed))

    return signing, signing.verifying_key().public_bytes()


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class PrivateKeyEntry:
    """One private key in a :class:`PrivateKeyFile`, held as its seed."""

    suite: str
    """The suite the key is for."""

    key_id: str
    """The key's id: for a signature key, the full hex SHA-256 of its suite and public key."""

    version: str
    """The key version, chosen when the key was added; it names the entry in its file."""

    seed: bytearray = attrs.field(repr=False, eq=False)
    """The seed. Whoever holds the entry overwrites it once done."""


def _encode_entries(entries: Iterable[PrivateKeyEntry]) -> bytearray:
    plaintext = bytearray()

    for entry in entries:
        for field in (entry.suite.encode(), entry.key_id.encode(), entry.version.encode()):
            plaintext.append(len(field))
            plaintext += field

        plaintext.append(len(entry.seed))
        plaintext += entry.seed

    return plaintext


def _decode_entries(plaintext: bytes) -> dict[str, PrivateKeyEntry]:
    view = memoryview(plaintext)
    fields: list[bytes] = []
    at = 0

    while at < len(view):
        end = at + 1 + view[at]

        if end > len(view):
            raise _unlock_failed()

        fields.append(bytes(view[at + 1 : end]))
        at = end

    if len(fields) % 4:
        raise _unlock_failed()

    entries: dict[str, PrivateKeyEntry] = {}

    try:
        for at in range(0, len(fields), 4):
            suite, key_id, version, seed = fields[at : at + 4]
            entry = PrivateKeyEntry(
                suite=suite.decode(),
                key_id=key_id.decode(),
                version=version.decode(),
                seed=bytearray(seed),
            )

            if entry.version in entries:
                raise _unlock_failed()

            entries[entry.version] = entry

    except UnicodeDecodeError:
        raise _unlock_failed() from None

    return entries


# ....................... #


@final
@attrs.define(slots=True, frozen=True)
class PassphraseKeyFile:
    """A file holding master keys sealed under a passphrase (Argon2id + AES-256-GCM).

    :meth:`create` writes a fresh random master key; :meth:`unlock` returns the key map
    for :meth:`~forze_kms.local.LockableKeyManagement.unlock` (or
    :class:`~forze_kms.local.LocalKeyManagement`). :meth:`change_passphrase`,
    :meth:`add_key` and :meth:`remove_key` re-seal the same file, so envelopes wrapped
    under a key that stays in it keep opening — adding and removing ids is the
    rotation overlap of :class:`~forze_kms.local.LocalKeyManagement`.

    Every write is atomic (a temporary file, fsync, rename, then a directory fsync) and
    leaves the file ``0600``; every read refuses a file another user owns or that is
    group- or world-writable. Each re-seal draws a fresh salt and nonce and uses this
    instance's parameters, so a rewrite also upgrades a file to them.
    """

    path: Path = attrs.field(converter=Path)
    """Where the key file lives. Its directory must exist."""

    iterations: int = 3
    """Argon2id passes (t) used when sealing."""

    lanes: int = 4
    """Argon2id parallelism (p) used when sealing."""

    memory_kib: int = 256 * 1024
    """Argon2id memory (m), in KiB, used when sealing: 256 MiB, four times the floor."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        _check_params((self.iterations, self.lanes, self.memory_kib))

    # ....................... #

    def create(self, passphrase: str, *, key_id: str = "k1") -> None:
        """Write a new key file holding one random master key under *key_id*.

        :param passphrase: The operator passphrase; must not be empty.
        :param key_id: The id the key directory's ``KeyRef`` will name.
        :raises CoreException: ``conflict`` (``core.crypto.key_file_exists``) — a file is
            already at :attr:`path`, and is left untouched; ``validation``
            (``core.crypto.key_file_input_invalid``) — an empty passphrase or a key id
            that is empty or longer than 255 UTF-8 bytes.
        """

        # Refused early, before the KDF runs; the publication below refuses again atomically,
        # so a creator that lands meanwhile keeps its file.
        if self.path.exists():
            raise _exists(self.path)

        self._write({key_id: bytearray(secure_random_bytes(_KEY_SIZE))}, passphrase, replace=False)

    # ....................... #

    def unlock(self, passphrase: str) -> dict[str, bytearray]:
        """Open the file and return its key map: key id → 32-byte master key.

        The keys come back as ``bytearray`` so the holder can overwrite them;
        :class:`~forze_kms.local.LockableKeyManagement` takes them over and does so on
        lock. CPU- and memory-heavy by design (the KDF): call it off the event loop.

        :raises CoreException: ``authentication`` (``core.crypto.unlock_failed``) — a
            wrong passphrase or a file that is not intact, indistinguishably;
            ``configuration`` — the file is unsafe (``core.crypto.key_file_unsafe``),
            cannot be read (``core.crypto.key_file_unreadable``), or names KDF parameters
            outside the accepted range (``core.crypto.key_file_kdf_out_of_bounds``).
        """

        raw = _read(self.path)

        if len(raw) == _HEADER.size + _TAG_SIZE:  # sealed, but holding no key
            raise _unlock_failed()

        return _decode_keys(_open(raw, _HEADER, (_MAGIC, _VERSION, _KDF_ARGON2ID), passphrase))

    # ....................... #

    def change_passphrase(self, old: str, new: str) -> None:
        """Re-seal the same master keys under *new*; envelopes stay valid.

        :raises CoreException: as :meth:`unlock` for *old*; ``validation``
            (``core.crypto.key_file_input_invalid``) for an empty *new*.
        """

        with self._opened(old) as keys:
            self._write(keys, new)

    # ....................... #

    def add_key(self, passphrase: str, key_id: str) -> None:
        """Add a random master key under *key_id*, keeping the others.

        The first half of a rotation: wire the new id as the directory's ``key_ref`` once
        every replica holds it, and the old id as ``previous_key_ref`` until re-encrypted.

        :raises CoreException: as :meth:`unlock`; ``conflict``
            (``core.crypto.master_key_exists``) — the id is already in the file.
        """

        with self._opened(passphrase) as keys:
            if key_id in keys:
                raise exc.conflict(
                    f"Key file already holds a master key {key_id!r}",
                    code="core.crypto.master_key_exists",
                )

            keys[key_id] = bytearray(secure_random_bytes(_KEY_SIZE))
            self._write(keys, passphrase)

    # ....................... #

    def remove_key(self, passphrase: str, key_id: str) -> None:
        """Remove the master key under *key_id*; every envelope it wrapped stops opening.

        The last step of a rotation, once nothing sealed under the key remains.

        :raises CoreException: as :meth:`unlock`; ``not_found``
            (``core.crypto.master_key_unknown``) — no such id; ``precondition``
            (``core.crypto.master_key_last``) — it is the only key left.
        """

        with self._opened(passphrase) as keys:
            if key_id not in keys:
                raise exc.not_found(
                    f"Key file holds no master key {key_id!r}",
                    code="core.crypto.master_key_unknown",
                )

            if len(keys) == 1:
                raise exc.precondition(
                    f"Master key {key_id!r} is the last one in the key file; add its "
                    "replacement first",
                    code="core.crypto.master_key_last",
                )

            _zero(keys.pop(key_id))
            self._write(keys, passphrase)

    # ....................... #

    @contextmanager
    def _opened(self, passphrase: str) -> Iterator[dict[str, bytearray]]:
        """The unlocked key map for a re-seal, overwritten once the block is done."""

        keys = self.unlock(passphrase)

        try:
            yield keys

        finally:
            for key in keys.values():
                _zero(key)

    # ....................... #

    @staticmethod
    def _kek(passphrase: str, salt: bytes, params: tuple[int, int, int]) -> bytes:
        iterations, lanes, memory_kib = params

        return Argon2id(
            salt=salt,
            length=_KEY_SIZE,
            iterations=iterations,
            lanes=lanes,
            memory_cost=memory_kib,
        ).derive(_normalized(passphrase))

    # ....................... #

    def _write(
        self,
        keys: Mapping[str, bytearray],
        passphrase: str,
        *,
        replace: bool = True,
    ) -> None:
        for key_id in keys:
            if not 0 < len(key_id.encode()) <= _MAX_KEY_ID_BYTES:
                raise _invalid_input(
                    f"A master key id must be 1 to {_MAX_KEY_ID_BYTES} UTF-8 bytes"
                )

        params = (self.iterations, self.lanes, self.memory_kib)

        _seal(
            self.path,
            lambda salt, nonce: _HEADER.pack(_MAGIC, _VERSION, _KDF_ARGON2ID, *params, salt, nonce),
            params,
            _encode_keys(keys),
            passphrase,
            replace=replace,
        )


# ....................... #


@final
@attrs.define(slots=True, frozen=True)
class PrivateKeyFile:
    """Private keys of one purpose sealed under a passphrase: FZKF version 2.

    Keep it apart from any master-key file, under its own passphrase, so a signing key and a
    key-encryption key never share a file or a passphrase. Each key is stored as its seed and
    named by its version. :meth:`create` and :meth:`add_key` draw a fresh seed through
    :func:`~forze.base.primitives.secure_random_bytes`; :meth:`unlock` returns the entries
    :meth:`~forze_kms.local.LocalSigner.unlocked` loads. Writes, reads and the KDF parameters
    follow :class:`PassphraseKeyFile`.

    :raises CoreException: ``configuration`` (``core.crypto.key_file_kdf_out_of_bounds``) for
        parameters outside the accepted range; ``validation``
        (``core.crypto.key_file_input_invalid``) for a purpose other than ``signature`` or
        ``kem``.
    """

    path: Path = attrs.field(converter=Path)
    """Where the key file lives. Its directory must exist."""

    purpose: CryptoPurpose = CryptoPurpose.SIGNATURE
    """What the keys are for: ``signature`` or ``kem``. A file of another purpose is refused."""

    iterations: int = 3
    """Argon2id passes (t) used when sealing."""

    lanes: int = 4
    """Argon2id parallelism (p) used when sealing."""

    memory_kib: int = 256 * 1024
    """Argon2id memory (m), in KiB, used when sealing."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        _check_params((self.iterations, self.lanes, self.memory_kib))

        if self.purpose not in _PURPOSE_CODES:
            raise _invalid_input("A private key file holds signature or kem keys")

    # ....................... #

    def create(self, passphrase: str, *, suite: str, version: str) -> None:
        """Write a new key file holding one new key of *suite*, under *version*.

        :param passphrase: The operator passphrase; must not be empty.
        :param suite: A suite of the file's purpose that this release generates keys for.
        :param version: The key version, 1 to 255 UTF-8 bytes.
        :raises CoreException: ``conflict`` (``core.crypto.key_file_exists``) for a file
            already at :attr:`path`, left untouched; ``validation``
            (``core.crypto.key_file_input_invalid``) for an empty passphrase, a version out
            of range or a suite of another purpose.
        """

        if self.path.exists():
            raise _exists(self.path)

        entry = self._new_entry(suite, version)

        try:
            self._write([entry], passphrase, replace=False)

        finally:
            _zero(entry.seed)

    # ....................... #

    def unlock(self, passphrase: str) -> dict[str, PrivateKeyEntry]:
        """Open the file and return its entries by version, seeds as ``bytearray``.

        CPU- and memory-heavy by design (the KDF): call it off the event loop.

        :raises CoreException: as :meth:`PassphraseKeyFile.unlock`, and ``configuration``
            (``core.crypto.key_file_purpose_mismatch``) for a file of another purpose.
        """

        raw = _read(self.path)
        code = _PURPOSE_CODES[self.purpose]
        found = raw[5] if raw[:5] == _MAGIC + bytes((_PRIVATE_VERSION,)) and len(raw) > 5 else None

        if found is not None and found != code and found in _PURPOSE_CODES.values():
            raise exc.configuration(
                f"Key file {self.path} holds keys of another purpose, not {self.purpose.value}",
                code="core.crypto.key_file_purpose_mismatch",
            )

        expected = (_MAGIC, _PRIVATE_VERSION, code, _KDF_ARGON2ID)

        return _decode_entries(_open(raw, _PRIVATE_HEADER, expected, passphrase))

    # ....................... #

    def change_passphrase(self, old: str, new: str) -> None:
        """Re-seal the same keys under *new*.

        :raises CoreException: as :meth:`unlock` for *old*; ``validation``
            (``core.crypto.key_file_input_invalid``) for an empty *new*.
        """

        with self._opened(old) as entries:
            self._write(entries.values(), new)

    # ....................... #

    def add_key(self, passphrase: str, *, suite: str, version: str) -> None:
        """Add a new key of *suite* under *version*, keeping the others.

        :raises CoreException: as :meth:`unlock` and :meth:`create`; ``conflict``
            (``core.crypto.private_key_exists``) for a version already in the file.
        """

        with self._opened(passphrase) as entries:
            if version in entries:
                raise exc.conflict(
                    f"Key file already holds a key version {version!r}",
                    code="core.crypto.private_key_exists",
                )

            # Held in the map the block overwrites, written or not.
            entries[version] = self._new_entry(suite, version)
            self._write(entries.values(), passphrase)

    # ....................... #

    def remove_key(self, passphrase: str, version: str) -> None:
        """Remove the key under *version* from the file.

        :raises CoreException: as :meth:`unlock`; ``not_found``
            (``core.crypto.private_key_unknown``) for no such version.
        """

        with self._opened(passphrase) as entries:
            if version not in entries:
                raise exc.not_found(
                    f"Key file holds no key version {version!r}",
                    code="core.crypto.private_key_unknown",
                )

            _zero(entries.pop(version).seed)
            self._write(entries.values(), passphrase)

    # ....................... #

    def _new_entry(self, suite: str, version: str) -> PrivateKeyEntry:
        if not 0 < len(version.encode()) <= _MAX_KEY_ID_BYTES:
            raise _invalid_input(f"A key version must be 1 to {_MAX_KEY_ID_BYTES} UTF-8 bytes")

        descriptor = SUITE_CATALOGUE.get(SuiteId(suite))

        # A suite with no seed, such as a JWS token's, is not one this file holds keys for.
        if (
            descriptor is None
            or descriptor.purpose is not self.purpose
            or "seed" not in descriptor.parameters
        ):
            # The id is not echoed, as at every other refusal of a suite outside the catalogue.
            raise _invalid_input(f"Not a catalogued {self.purpose.value} suite")

        seed = bytearray(secure_random_bytes(int(descriptor.parameters["seed"])))
        _, public_key = signing_key_from_seed(suite, seed)

        return PrivateKeyEntry(
            suite=suite, key_id=local_key_id(suite, public_key), version=version, seed=seed
        )

    # ....................... #

    @contextmanager
    def _opened(self, passphrase: str) -> Iterator[dict[str, PrivateKeyEntry]]:
        """The unlocked entries for a re-seal, their seeds overwritten once the block is done."""

        entries = self.unlock(passphrase)

        try:
            yield entries

        finally:
            for entry in entries.values():
                _zero(entry.seed)

    # ....................... #

    def _write(
        self,
        entries: Iterable[PrivateKeyEntry],
        passphrase: str,
        *,
        replace: bool = True,
    ) -> None:
        params = (self.iterations, self.lanes, self.memory_kib)
        code = _PURPOSE_CODES[self.purpose]

        _seal(
            self.path,
            lambda salt, nonce: _PRIVATE_HEADER.pack(
                _MAGIC, _PRIVATE_VERSION, code, _KDF_ARGON2ID, *params, salt, nonce
            ),
            params,
            _encode_entries(entries),
            passphrase,
            replace=replace,
        )


# ....................... #


def _kek(passphrase: str, salt: bytes, params: tuple[int, int, int]) -> bytes:
    return PassphraseKeyFile._kek(passphrase, salt, params)  # pyright: ignore[reportPrivateUsage]


def _open(
    raw: bytes,
    header: struct.Struct,
    expected: tuple[object, ...],
    passphrase: str,
) -> bytes:
    """The plaintext of a sealed file whose fixed header fields are *expected*.

    The KDF parameters are checked against the floor and the ceiling before deriving.
    """

    if not header.size + _TAG_SIZE <= len(raw) <= _MAX_FILE_BYTES:
        raise _unlock_failed()

    *fixed, iterations, lanes, memory_kib, salt, nonce = header.unpack_from(raw)

    if tuple(fixed) != expected:
        raise _unlock_failed()

    params = (iterations, lanes, memory_kib)
    _check_params(params)

    try:
        return AESGCM(_kek(passphrase, salt, params)).decrypt(
            nonce, raw[header.size :], raw[: header.size]
        )

    except InvalidTag:
        raise _unlock_failed() from None


def _seal(
    path: Path,
    pack_header: Callable[[bytes, bytes], bytes],
    params: tuple[int, int, int],
    plaintext: bytearray,
    passphrase: str,
    *,
    replace: bool,
) -> None:
    """Seal *plaintext* under *passphrase* with a fresh salt and nonce, and land it at *path*.

    The plaintext buffer is overwritten once sealed.
    """

    try:
        if not passphrase:
            raise _invalid_input("A key file passphrase must not be empty")

        salt = secure_random_bytes(_SALT_SIZE)
        nonce = secure_random_bytes(_NONCE_SIZE)
        header = pack_header(salt, nonce)
        sealed = header + AESGCM(_kek(passphrase, salt, params)).encrypt(nonce, plaintext, header)

    finally:
        _zero(plaintext)

    # Unlock refuses a larger file, so writing one would lock the keys away for good.
    if len(sealed) > _MAX_FILE_BYTES:
        raise _invalid_input(
            f"The key file would be {len(sealed)} bytes, over the {_MAX_FILE_BYTES} an "
            "unlock reads; remove a key id or use shorter ones"
        )

    _land(path, sealed, replace=replace)


def _read(path: Path) -> bytes:
    try:
        descriptor = os.open(path, os.O_RDONLY)

    except OSError as error:
        raise exc.configuration(
            f"Key file {path} cannot be read: {error.strerror}",
            code="core.crypto.key_file_unreadable",
        ) from error

    # Judged on the open descriptor, not the path, so the file checked is the one read.
    try:
        _refuse_unsafe(path, os.fstat(descriptor))

    except BaseException:
        os.close(descriptor)

        raise

    with os.fdopen(descriptor, "rb") as handle:
        return handle.read(_MAX_FILE_BYTES + 1)


def _land(path: Path, blob: bytes, *, replace: bool) -> None:
    """Put *blob* at *path* whole or not at all, and make the rename durable.

    :param path: Where the key file lives.
    :param blob: The sealed file.
    :param replace: Replace a file already at *path*; otherwise publish only when
        none is there, atomically, and refuse with ``core.crypto.key_file_exists``.
    """

    directory = path.parent
    descriptor, staged = tempfile.mkstemp(dir=directory, prefix=f".{path.name}.")

    try:
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(blob)
            handle.flush()
            os.fsync(handle.fileno())

        if replace:
            os.replace(staged, path)

        else:
            try:
                os.link(staged, path)  # fails, atomically, on an existing file

            except FileExistsError as e:
                raise _exists(path) from e

            Path(staged).unlink()

    except BaseException:
        Path(staged).unlink(missing_ok=True)

        raise

    directory_descriptor = os.open(directory, os.O_RDONLY)

    try:
        os.fsync(directory_descriptor)

    finally:
        os.close(directory_descriptor)
