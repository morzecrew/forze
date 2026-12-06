"""Deps module registering the envelope-encryption keyring as a singleton.

The production counterpart to the crypto wiring `forze_mock` does for tests: give
it a key backend (e.g. ``VaultTransitKeyManagement``) and a key directory
(single-key or per-tenant/BYOK), and it composes a process-wide :class:`Keyring`
and registers the whole crypto stack under its dep keys. Integrations that opt
into encryption (object storage, field codecs) resolve ``KeyringDepKey`` from here.
"""

from typing import Any, Final, final

import attrs

from forze.application.contracts.base import EncryptionReach
from forze.application.contracts.crypto import (
    AeadDepKey,
    AesGcmAead,
    CryptoEvidence,
    CryptoEvidenceDepKey,
    CryptoEvidenceSource,
    CryptoPolicy,
    CryptoPolicyDepKey,
    CryptoPurpose,
    DeterministicCipherDepKey,
    KeyDirectoryDepKey,
    KeyDirectoryPort,
    KeyManagementDepKey,
    KeyManagementPort,
    KeyringDepKey,
    RequiredReachDepKey,
    SuiteId,
)
from forze.application.contracts.deps import DepKey, Deps
from forze.application.integrations.crypto import (
    DeterministicFieldCipher,
    InMemoryCryptoEvidenceLedger,
    Keyring,
)
from forze.base.crypto import DEFAULT_MAX_CHUNK_SIZE, Aead, v1_suite
from forze.base.exceptions import CoreException

# ----------------------- #

_DETERMINISTIC_SUITE: Final = SuiteId("fzsiv1/aes-256-siv")
_FORMATS: Final = ("fzev1", "fzec1")

# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class CryptoDepsModule:
    """Register the key manager, AEAD, key directory, and composed keyring."""

    kms: KeyManagementPort
    """Key backend that wraps/unwraps data keys (the KEK never leaves it)."""

    directory: KeyDirectoryPort
    """Resolves a tenant to its key-encryption-key reference (single-key or per-tenant)."""

    aead: Aead = attrs.field(factory=AesGcmAead)
    """Local authenticated cipher; defaults to AES-256-GCM."""

    max_dek_messages: int = 1 << 20
    """Data-key reuse bound passed to the keyring."""

    dek_ttl_seconds: float | None = None
    """Optional lifetime (seconds) for a cached plaintext data key on both the encrypt
    and decrypt paths, forwarded to the keyring. ``None`` (default) keeps a data key
    until LRU eviction or restart — so a KEK rotation/revocation only takes effect after
    a restart. Set a TTL to bound that window (see :class:`Keyring.dek_ttl_seconds`)."""

    decrypt_cache_max: int = 1024
    """Maximum unwrapped data keys the keyring keeps on the decrypt path (LRU)."""

    enc_cache_max: int = 1024
    """Maximum active data keys / tenant→key entries the keyring keeps (LRU). Bounds
    memory in deployments with many distinct tenants/keys; eviction just re-fetches."""

    max_chunk_size: int = DEFAULT_MAX_CHUNK_SIZE
    """Largest declared chunk size the keyring reads from a chunked stream (see
    :class:`Keyring.max_chunk_size`). Raise it only to read objects written with a larger
    chunk."""

    deterministic_root: bytes | None = attrs.field(default=None, repr=False)
    """Stable root secret (>= 32 bytes) enabling searchable (deterministic) fields.

    When set, a :class:`DeterministicFieldCipher` is registered under
    ``DeterministicCipherDepKey``. Long-lived: rotating it requires re-encrypting
    searchable fields. Load it from a secret store (e.g. Vault) at startup."""

    deterministic_previous_root: bytes | None = attrs.field(default=None, repr=False)
    """Prior deterministic root, set only during a rotation overlap.

    While set, new writes use :attr:`deterministic_root` but reads and equality
    queries also match values written under this previous root. Run
    ``reencrypt_documents`` to re-index every searchable value under the new root,
    then drop this. Ignored unless :attr:`deterministic_root` is also set."""

    required_reach: EncryptionReach | None = None
    """Deployment-wide minimum encryption *reach* for messaging routes (``None`` = no floor).

    When set (``at_rest`` or ``end_to_end``), every outbox and direct-transport
    (queue/stream/pub-sub) route whose declared reach is weaker is refused at resolve, so a
    payload can never travel through a store or broker more exposed than the deployment
    allows. A transport has no ``at_rest`` level, so an ``at_rest`` floor forces it to
    ``end_to_end``."""

    required_crypto: CryptoPolicy | None = None
    """The deployment's crypto policy, assessed when the deps registry freezes (``None`` = no
    policy: nothing is registered or judged, and the reported evidence is kept unjudged).

    Registered under ``CryptoPolicyDepKey``, with a runtime evidence ledger under
    ``CryptoEvidenceDepKey`` whose records expire after the policy's ``evidence_ttl``. In
    ``enforce`` mode every finding that does not pass is a wiring finding a production posture
    refuses; in ``report`` mode it is only logged. Independent of :attr:`required_reach` and of
    every route's ``required_encryption``."""

    # ....................... #

    def crypto_evidence(self) -> tuple[CryptoEvidence, ...]:
        """Evidence for the components that cannot report it themselves.

        One record per keyring format (``crypto.keyring/fzev1`` and ``crypto.keyring/fzec1``),
        naming the suite of :attr:`aead` and carrying the key backend's data-key size when it
        reports one, one record per size when it reports several. An AEAD outside the catalogue
        names no suite and carries the ``unobservable`` limitation, so it reads ``unknown``
        under any storage requirement. A record for the deterministic cipher when
        :attr:`deterministic_root` is set. For a key backend that reports nothing, a presence
        record that reads ``unknown`` under every requirement it matches. Read from
        configuration only.
        """

        backend = (
            tuple(self.kms.crypto_evidence())
            if isinstance(self.kms, CryptoEvidenceSource)
            else None
        )
        # Every size the backend reports gets its own record, so a smaller one is judged too.
        # De-duplicated in report order, never sorted: a size may be text beside a number.
        dek_sizes = list(
            dict.fromkeys(
                record.parameters["key"]
                for record in backend or ()
                if record.purpose is CryptoPurpose.KEY_WRAP and "key" in record.parameters
            )
        )
        suites = {encoding: self._aead_suite(chunked=encoding == "fzec1") for encoding in _FORMATS}
        # An AEAD outside the catalogue names no construction, so it cannot back a pass under
        # any storage requirement, even one that names no suite.
        records = [
            CryptoEvidence(
                component=f"crypto.keyring/{encoding}",
                purpose=CryptoPurpose.AEAD_STORAGE,
                implementation=type(self.aead).__qualname__,
                configured_suite=suites[encoding],
                parameters={} if size is None else {"key": size},
                limitations=frozenset() if suites[encoding] else frozenset({"unobservable"}),
            )
            for encoding in _FORMATS
            for size in dek_sizes or (None,)
        ]

        if backend is None:
            records.append(
                CryptoEvidence(
                    component=KeyManagementDepKey.name,
                    purpose=CryptoPurpose.KEY_WRAP,
                    implementation=type(self.kms).__qualname__,
                    limitations=frozenset({"unobservable"}),
                )
            )

        if self.deterministic_root is not None:
            records.append(
                CryptoEvidence(
                    component=DeterministicCipherDepKey.name,
                    purpose=CryptoPurpose.DETERMINISTIC,
                    implementation=DeterministicFieldCipher.__qualname__,
                    configured_suite=_DETERMINISTIC_SUITE,
                )
            )

        return tuple(records)

    # ....................... #

    def _aead_suite(self, *, chunked: bool) -> SuiteId | None:
        try:
            return v1_suite(self.aead.algorithm, chunked=chunked).id

        except CoreException:
            return None

    # ....................... #

    def __call__(self) -> Deps:
        keyring = Keyring(
            kms=self.kms,
            aead=self.aead,
            directory=self.directory,
            max_dek_messages=self.max_dek_messages,
            decrypt_cache_max=self.decrypt_cache_max,
            enc_cache_max=self.enc_cache_max,
            dek_ttl_seconds=self.dek_ttl_seconds,
            max_chunk_size=self.max_chunk_size,
        )

        deps: dict[DepKey[Any], Any] = {
            KeyManagementDepKey: self.kms,
            AeadDepKey: self.aead,
            KeyDirectoryDepKey: self.directory,
            KeyringDepKey: keyring,
        }

        if self.deterministic_root is not None:
            deps[DeterministicCipherDepKey] = DeterministicFieldCipher(
                root=self.deterministic_root,
                previous_root=self.deterministic_previous_root,
            )

        if self.required_reach is not None:
            deps[RequiredReachDepKey] = self.required_reach

        if self.required_crypto is not None:
            deps[CryptoPolicyDepKey] = self.required_crypto
            deps[CryptoEvidenceDepKey] = InMemoryCryptoEvidenceLedger(
                ttl=self.required_crypto.evidence_ttl
            )

        return Deps.plain(deps)
