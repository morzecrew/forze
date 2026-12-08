"""Deps module registering the envelope-encryption keyring as a singleton.

The production counterpart to the crypto wiring `forze_mock` does for tests: give
it a key backend (e.g. ``VaultTransitKeyManagement``) and a key directory
(single-key or per-tenant/BYOK), and it composes a process-wide :class:`Keyring`
and registers the whole crypto stack under its dep keys. Integrations that opt
into encryption (object storage, field codecs) resolve ``KeyringDepKey`` from here.
"""

from typing import Any, final

import attrs

from forze.application.contracts.base import EncryptionReach
from forze.application.contracts.crypto import (
    AeadDepKey,
    AesGcmAead,
    CryptoEvidenceDepKey,
    CryptoPolicy,
    CryptoPolicyDepKey,
    DataKeyBudget,
    DeterministicCipherDepKey,
    KeyDirectoryDepKey,
    KeyDirectoryPort,
    KeyManagementDepKey,
    KeyManagementPort,
    KeyringDepKey,
    RequiredReachDepKey,
)
from forze.application.contracts.deps import DepKey, Deps
from forze.application.integrations.crypto import (
    DeterministicFieldCipher,
    InMemoryCryptoEvidenceLedger,
    Keyring,
)
from forze.base.crypto import DEFAULT_MAX_CHUNK_SIZE, Aead
from forze.base.exceptions import exc

# ----------------------- #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class CryptoDepsModule:
    """Register the key manager, AEAD, key directory, and composed keyring.

    :raises CoreException: ``configuration``: ``core.crypto.policy_below_floor`` when the
        policy's epoch is below :attr:`security_floor`, ``core.crypto.policy_declaration`` when
        the floor is malformed.
    """

    kms: KeyManagementPort
    """Key backend that wraps/unwraps data keys (the KEK never leaves it)."""

    directory: KeyDirectoryPort
    """Resolves a tenant to its key-encryption-key reference (single-key or per-tenant)."""

    aead: Aead = attrs.field(factory=AesGcmAead)
    """Local authenticated cipher; defaults to AES-256-GCM."""

    budget: DataKeyBudget | None = None
    """How far the keyring may use one data key, sealing and opening apart (see
    :class:`DataKeyBudget`). ``None`` keeps the keyring's defaults: ``2**20`` seals per
    active data key and no TTL, so a KEK rotation or revocation reaches cached keys only
    at their use bound, eviction or a restart. Refused together with either alias below set
    to anything but its default."""

    max_dek_messages: int = 1 << 20
    """Alias forwarded to the keyring: sets :attr:`DataKeyBudget.encrypt_max_uses`. Its
    default is the budget's own and is not forwarded, so it stands beside a budget."""

    dek_ttl_seconds: float | None = None
    """Alias forwarded to the keyring: sets both TTLs of the budget, in seconds."""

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
    every route's ``required_encryption``.

    The keyring takes it too, as :attr:`Keyring.policy`: values sealed under another framework
    AEAD read beside those of :attr:`aead` once its read set permits them. The suites of
    :attr:`aead` always read; with no policy they are the only ones."""

    security_floor: int = 0
    """The lowest crypto policy epoch this deployment may run (``0`` = no floor, nothing is
    compared). Set it from configuration that an image rollback does not revert, such as an
    environment variable.

    Construction compares a floor above ``0`` with the ``epoch`` of :attr:`required_crypto`, or
    ``0`` when there is no policy. One below it raises ``configuration`` (``core.crypto.policy_below_floor``) in
    every environment: the refusal is raised, not a posture finding, so no ``Exempt`` lifts it.
    A floor that is not an ``int`` of at least ``0`` raises ``configuration``
    (``core.crypto.policy_declaration``)."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        floor: object = self.security_floor  # often read from settings, so checked at runtime

        if isinstance(floor, bool) or not isinstance(floor, int) or floor < 0:
            raise exc.configuration(
                "CryptoDepsModule: security_floor must be an int of at least 0",
                code="core.crypto.policy_declaration",
            )

        epoch = 0 if self.required_crypto is None else self.required_crypto.epoch

        if floor and epoch < floor:
            raise exc.configuration(
                f"Crypto policy epoch {epoch} is below the security floor {floor}",
                code="core.crypto.policy_below_floor",
            )

    # ....................... #

    def __call__(self) -> Deps:
        keyring = Keyring(
            kms=self.kms,
            aead=self.aead,
            directory=self.directory,
            budget=self.budget,
            max_dek_messages=(
                None
                if self.max_dek_messages == DataKeyBudget().encrypt_max_uses
                else self.max_dek_messages
            ),
            decrypt_cache_max=self.decrypt_cache_max,
            enc_cache_max=self.enc_cache_max,
            dek_ttl_seconds=self.dek_ttl_seconds,
            max_chunk_size=self.max_chunk_size,
            policy=self.required_crypto,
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
