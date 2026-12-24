"""Contracts for envelope encryption: key management, the cipher, and policy.

Re-exports the dependency-light primitives and the suite vocabulary from
:mod:`forze.base.crypto` for a single import surface, and adds the async key-management
port, the orchestrating :class:`EnvelopeCipher`, dependency keys, the
``required_encryption`` floor, and crypto assurance: requirements, evidence, findings and
policies.
"""

from forze.base.crypto import (
    Aead,
    AesGcmAead,
    ChaCha20Poly1305Aead,
    CryptoProperty,
    CryptoPurpose,
    EncryptedEnvelope,
    ParsedEnvelope,
    SuiteDescriptor,
    SuiteId,
    is_envelope,
    pack_envelope,
    parse_envelope,
    unpack_envelope,
)

from .assurance import (
    COMPATIBLE,
    CRYPTO_METRIC_LABELS,
    PQ_DIVERSE,
    PQ_HIGH,
    PQ_STANDARD,
    REPORTED_PURPOSES,
    CryptoAssessment,
    CryptoEvidence,
    CryptoEvidenceSource,
    CryptoFinding,
    CryptoOperation,
    CryptoPolicy,
    CryptoRequirement,
    CryptoScope,
    CryptoSuiteUse,
    CryptoSuiteUser,
    EvidenceLevel,
    FindingReason,
    FindingStatus,
    KeyCustody,
    Limitation,
    assess,
    ensure_evidence,
)
from .cipher import EnvelopeCipher, key_backend_evidence
from .deps import (
    AeadDepKey,
    CryptoEvidenceDepKey,
    CryptoPolicyDepKey,
    DeterministicCipherDepKey,
    KeyDirectoryDepKey,
    KeyManagementDepKey,
    KeyringDepKey,
    RequiredReachDepKey,
)
from .directory import (
    KeyDirectoryPort,
    KeyDirectoryWithPrevious,
    StaticKeyDirectory,
    SyncKeyDirectoryPort,
    SyncKeyDirectoryWithPrevious,
    TenantTemplateKeyDirectory,
)
from .field_encryption import FieldEncryption, validate_sealed_by
from .floor import (
    DEFAULT_MAX_GRANT,
    SECURITY_EPOCH,
    RecoveryGrant,
    SecurityFloorDepKey,
    SecurityFloorRecord,
    SecurityFloorState,
    floor_record_id,
    keyset_floor_name,
    migration_floor_name,
    security_floor_contributions,
    security_floor_spec,
)
from .payload_envelope import (
    ENCRYPTED_PAYLOAD_KEY,
    encrypted_payload_ciphertext,
    is_encrypted_payload,
    looks_encrypted_body,
    wrap_encrypted_payload,
)
from .plaintext import (
    PLAINTEXT_PLANES,
    PLAINTEXT_REJECTED_CODE,
    REJECT_ONLY_PLANES,
    TOLERATE,
    LegacyPlaintext,
    PlaintextAcceptance,
    PlaintextAcceptanceDepKey,
    PlaintextGate,
    plaintext_gate,
    plaintext_reads,
)
from .ports import (
    BytesCipherPort,
    ChunkedStreamOpener,
    CryptoEvidenceLedgerPort,
    DeterministicFieldCipherPort,
    FieldCipherPort,
    KeyManagementPort,
    KeyringPort,
    LockableKeyManagementPort,
    StreamingBytesCipherPort,
    SyncKeyManagementPort,
)
from .retirement import (
    RetirementProof,
    RetirementProofCallable,
    RetirementRecord,
    retirement_gate_passes,
)
from .value_objects import CryptoKeyringStats, DataKey, DataKeyBudget, KeyIdentity, KeyRef
from .wiring import (
    EncryptionTier,
    encryption_satisfies,
    validate_required_encryption,
    validate_required_reach,
)

# ----------------------- #

__all__ = [
    # primitives (re-exported from forze.base.crypto)
    "Aead",
    "AesGcmAead",
    "ChaCha20Poly1305Aead",
    "EncryptedEnvelope",
    "ParsedEnvelope",
    "is_envelope",
    "pack_envelope",
    "parse_envelope",
    "unpack_envelope",
    # key management + cipher
    "KeyManagementPort",
    "SyncKeyManagementPort",
    "LockableKeyManagementPort",
    "KeyRef",
    "KeyIdentity",
    "DataKey",
    "DataKeyBudget",
    "CryptoKeyringStats",
    "EnvelopeCipher",
    "key_backend_evidence",
    "BytesCipherPort",
    "FieldCipherPort",
    "ChunkedStreamOpener",
    "KeyringPort",
    "StreamingBytesCipherPort",
    "DeterministicFieldCipherPort",
    # key directory (tenant → key)
    "KeyDirectoryPort",
    "KeyDirectoryWithPrevious",
    "SyncKeyDirectoryPort",
    "SyncKeyDirectoryWithPrevious",
    "StaticKeyDirectory",
    "TenantTemplateKeyDirectory",
    # field-encryption policy
    "FieldEncryption",
    "validate_sealed_by",
    # deps
    "KeyManagementDepKey",
    "AeadDepKey",
    "KeyDirectoryDepKey",
    "KeyringDepKey",
    "DeterministicCipherDepKey",
    "RequiredReachDepKey",
    "CryptoPolicyDepKey",
    "CryptoEvidenceDepKey",
    # wiring policy
    "EncryptionTier",
    "encryption_satisfies",
    "validate_required_encryption",
    "validate_required_reach",
    # suites and assurance
    "CryptoPurpose",
    "CryptoProperty",
    "SuiteId",
    "SuiteDescriptor",
    "CryptoScope",
    "EvidenceLevel",
    "KeyCustody",
    "Limitation",
    "REPORTED_PURPOSES",
    "CRYPTO_METRIC_LABELS",
    "CryptoOperation",
    "CryptoRequirement",
    "CryptoEvidence",
    "CryptoEvidenceSource",
    "CryptoSuiteUse",
    "CryptoSuiteUser",
    "FindingStatus",
    "FindingReason",
    "CryptoFinding",
    "CryptoAssessment",
    "CryptoPolicy",
    "COMPATIBLE",
    "PQ_STANDARD",
    "PQ_HIGH",
    "PQ_DIVERSE",
    "assess",
    "ensure_evidence",
    "CryptoEvidenceLedgerPort",
    # key retirement
    "RetirementProof",
    "RetirementProofCallable",
    "RetirementRecord",
    "retirement_gate_passes",
    # plaintext acceptance
    "LegacyPlaintext",
    "PlaintextAcceptance",
    "PlaintextAcceptanceDepKey",
    "PlaintextGate",
    "TOLERATE",
    "PLAINTEXT_PLANES",
    "PLAINTEXT_REJECTED_CODE",
    "REJECT_ONLY_PLANES",
    "plaintext_gate",
    "plaintext_reads",
    # security floor
    "DEFAULT_MAX_GRANT",
    "SECURITY_EPOCH",
    "RecoveryGrant",
    "SecurityFloorDepKey",
    "SecurityFloorRecord",
    "SecurityFloorState",
    "floor_record_id",
    "keyset_floor_name",
    "migration_floor_name",
    "security_floor_contributions",
    "security_floor_spec",
    # whole-payload encrypted-message marker
    "ENCRYPTED_PAYLOAD_KEY",
    "wrap_encrypted_payload",
    "is_encrypted_payload",
    "encrypted_payload_ciphertext",
    "looks_encrypted_body",
]
