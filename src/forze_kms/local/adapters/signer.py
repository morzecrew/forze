"""A digital signer whose private key lives in this process, loaded from a private key file.

:class:`LocalSigner` signs ``fzsig1/ml-dsa-65``, ``fzsig1/ml-dsa-87`` or ``fzsig1/ed25519``
with one key version, under the empty context. Each signature runs off the event loop
(``run_cpu``), at most ``max_concurrent`` at a time. :meth:`LocalSigner.lock` drops the key
and overwrites its seed; pass it to :meth:`~forze_kms.local.LockableKeyManagement.on_lock` so
one lock drops both the master keys and the signing key.

**Threat model, honestly:** the key is software custody, in process memory between the
unlock and the lock. Overwriting the seed is best effort, and the expanded key inside the
native object cannot be reached to overwrite it.
"""

import asyncio
from typing import NoReturn, final

import attrs

from forze.application.contracts.crypto import (
    CryptoEvidence,
    CryptoPurpose,
    KeyCustody,
    KeyIdentity,
    SuiteId,
)
from forze.application.contracts.crypto.signing import ExternalMu, Signature, VerificationKey
from forze.base.asyncio import run_to_completion
from forze.base.crypto.mldsa import MlDsaSigningKey
from forze.base.crypto.signatures import local_key_id
from forze.base.exceptions import exc
from forze.base.primitives import run_cpu

from ..key_file import (
    PrivateKeyEntry,
    PrivateKeyFile,
    SigningKey,
    _zero,  # pyright: ignore[reportPrivateUsage]
    signing_key_from_seed,
)
from .key_management import _locked  # pyright: ignore[reportPrivateUsage]

# ----------------------- #

_PROVIDER = "local"


# ....................... #


@final
@attrs.define(slots=True, eq=False, init=False)
class LocalSigner:
    """Signs with a private key held in process, pinned to one key version.

    Build it from an entry of a :class:`~forze_kms.local.PrivateKeyFile`, usually through
    :meth:`unlocked`. Its identity is ``("local", <key id>, <version>)``, the key id being the
    full hex SHA-256 of the suite and the public key. While locked, every sign raises
    ``unavailable`` (``core.crypto.locked``); a locked signer stays locked, and unlocking again
    builds a new one.

    :raises CoreException: ``validation`` (``core.crypto.key_invalid``) for an entry whose seed
        does not give the key its id names, or a suite this release does not sign with
        locally; ``configuration`` for a ``max_concurrent`` below 1.
    """

    verification_key: VerificationKey
    """The public key and the identity of the key version, for a keyset entry."""

    max_concurrent: int
    """The most signatures this signer computes at once; the rest wait."""

    _native: SigningKey | None = attrs.field(repr=False)
    _seed: bytearray = attrs.field(repr=False)
    _slots: asyncio.Semaphore = attrs.field(repr=False)

    # ....................... #

    def __init__(self, entry: PrivateKeyEntry, *, max_concurrent: int = 4) -> None:
        if max_concurrent < 1:
            raise exc.configuration("max_concurrent must be at least 1")

        native, public_key = signing_key_from_seed(entry.suite, entry.seed)
        key = VerificationKey(
            key=KeyIdentity(
                provider=_PROVIDER,
                key_id=entry.key_id,
                version=entry.version,
                algorithm=native.parameter_set
                if isinstance(native, MlDsaSigningKey)
                else "ed25519",
                purpose=CryptoPurpose.SIGNATURE,
                scope=None,
            ),
            suite=entry.suite,
            public_key=public_key,
        )

        if local_key_id(entry.suite, public_key) != entry.key_id:
            raise exc.validation(
                "The key file entry's key id does not match its key",
                code="core.crypto.key_invalid",
            )

        self.verification_key = key
        self.max_concurrent = max_concurrent
        self._native = native
        self._seed = entry.seed
        self._slots = asyncio.Semaphore(max_concurrent)

    # ....................... #

    @classmethod
    def unlocked(
        cls,
        key_file: PrivateKeyFile,
        passphrase: str,
        *,
        version: str,
        max_concurrent: int = 4,
    ) -> "LocalSigner":
        """Open *key_file* and load the key under *version*. Runs the KDF: call it off the loop.

        :raises CoreException: as :meth:`~forze_kms.local.PrivateKeyFile.unlock`;
            ``configuration`` (``core.crypto.key_file_purpose_mismatch``) for a file that does
            not hold signature keys; ``not_found`` (``core.crypto.private_key_unknown``) for no
            such version.
        """

        if key_file.purpose is not CryptoPurpose.SIGNATURE:
            raise exc.configuration(
                f"Key file {key_file.path} holds keys of another purpose, not signature",
                code="core.crypto.key_file_purpose_mismatch",
            )

        entries = key_file.unlock(passphrase)
        entry = entries.pop(version, None)

        for other in entries.values():
            _zero(other.seed)

        if entry is None:
            raise exc.not_found(
                f"Key file holds no key version {version!r}",
                code="core.crypto.private_key_unknown",
            )

        try:
            return cls(entry, max_concurrent=max_concurrent)

        except BaseException:
            _zero(entry.seed)

            raise

    # ....................... #

    @property
    def key(self) -> KeyIdentity:
        """The key version this signer is pinned to."""

        return self.verification_key.key

    @property
    def suite(self) -> str:
        """The signature suite."""

        return self.verification_key.suite

    @property
    def max_message_bytes(self) -> None:
        """Unbounded: a local key signs a message of any length."""

        return None

    @property
    def locked(self) -> bool:
        """Whether the key was dropped."""

        return self._native is None

    # ....................... #

    def lock(self) -> None:
        """Drop the key and overwrite its seed. A sign already computing completes; no sign
        that takes its turn after this sees the key."""

        self._native = None
        _zero(self._seed)

    # ....................... #

    def crypto_evidence(self) -> tuple[CryptoEvidence, ...]:
        """One ``signature`` record: the suite and software custody, locked or not."""

        return (
            CryptoEvidence(
                component="signer.local",
                purpose=CryptoPurpose.SIGNATURE,
                implementation="forze_kms.local",
                configured_suite=SuiteId(self.suite),
                custody=KeyCustody.SOFTWARE,
            ),
        )

    # ....................... #

    async def sign(self, message: bytes) -> Signature:
        """Sign exactly *message* under the empty context.

        :raises CoreException: ``unavailable`` (``core.crypto.locked``) once locked.
        """

        async with self._slots:
            native = self._unlocked()
            # A native call runs on when its caller is cancelled: the slot waits for it.
            value = await run_to_completion(run_cpu(native.sign, message))

        return self._signature(value)

    # ....................... #

    async def sign_mu(self, mu: ExternalMu) -> Signature:
        """Sign an external mu with an ML-DSA key.

        :raises CoreException: ``unavailable`` (``core.crypto.locked``) once locked;
            ``configuration`` (``core.crypto.signer_refused``) for an Ed25519 key.
        """

        async with self._slots:
            native = self._unlocked()

            if not isinstance(native, MlDsaSigningKey):
                raise exc.configuration(
                    "An Ed25519 key signs no external mu", code="core.crypto.signer_refused"
                )

            value = await run_to_completion(run_cpu(native.sign_mu, mu.value))

        return self._signature(value)

    # ....................... #

    def _unlocked(self) -> SigningKey:
        native = self._native

        if native is None:
            raise _locked()

        return native

    # ....................... #

    def _signature(self, value: bytes) -> Signature:
        key = self.key

        return Signature(
            suite=self.suite,
            provider=key.provider,
            key_id=key.key_id,
            key_version=key.version or "",
            value=value,
        )

    # ....................... #

    def __getstate__(self) -> NoReturn:
        raise TypeError("A local signer holds a private key and is never pickled or copied")
