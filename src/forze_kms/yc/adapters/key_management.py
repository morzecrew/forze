""":class:`~forze.application.contracts.crypto.KeyManagementPort` adapter for Yandex Cloud KMS.

Yandex Cloud KMS is *not* AWS-API-compatible (only Yandex Object Storage speaks the
S3 API), but it does have a native data-key API, so — like AWS KMS and unlike GCP —
the backend mints the data key: ``generate_data_key`` maps to
``SymmetricCrypto.GenerateDataKey`` and ``unwrap_data_key`` to
``SymmetricCrypto.Decrypt``. The key-encryption key never leaves KMS.

:class:`~forze.application.contracts.crypto.KeyRef.key_id` is a Yandex Cloud
symmetric key id. Key rotation is transparent — ``Decrypt`` reads the version from the
ciphertext, so a data key wrapped before a rotation still decrypts afterwards. Yandex
Cloud *does* report the wrapping version, so ``DataKey.key_version`` carries it for
observability; nothing depends on it. Wire it with a keyring, e.g.::

    Keyring(
        kms=YcKmsKeyManagement(client=kms_client),
        aead=AesGcmAead(),
        directory=StaticKeyDirectory(KeyRef(key_id="abj...")),
    )
"""

from typing import final

import attrs

from forze.application.contracts.crypto import (
    CryptoEvidence,
    CryptoPurpose,
    DataKey,
    KeyCustody,
    KeyManagementDepKey,
    KeyRef,
)
from forze.base.exceptions import exc

from ..kernel.client import YcKmsClientPort

# ----------------------- #

_ALGORITHMS: dict[int, str] = {16: "AES_128", 32: "AES_256"}
"""DEK byte length → Yandex Cloud ``SymmetricAlgorithm`` name. AES-256 (32 bytes) is
the default and matches the keyring's ``AesGcmAead``."""


# ....................... #


@final
@attrs.define(slots=True)
class YcKmsKeyManagement:
    """Envelope key management backed by Yandex Cloud KMS."""

    client: YcKmsClientPort
    """Yandex Cloud KMS client wrapping ``GenerateDataKey`` / ``Decrypt``."""

    dek_bytes: int = 32
    """Data-key length in bytes: 32 (AES-256) by default, the only length the shipped
    ciphers seal under. 16 (AES-128) suits only an AEAD built for 128-bit keys; values
    already sealed under a 16-byte key still decrypt either way."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        if self.dek_bytes not in _ALGORITHMS:
            raise exc.configuration(
                f"YC KMS data-key length must be one of {sorted(_ALGORITHMS)} bytes",
                code="core.crypto.dek_length_unsupported",
            )

    # ....................... #

    def crypto_evidence(self) -> tuple[CryptoEvidence, ...]:
        """Remote custody and the data-key size. No suite: the key-encryption algorithm is
        the provider's, and nothing here asks the provider for it."""

        return (
            CryptoEvidence(
                component=f"{KeyManagementDepKey.name}.yc",
                purpose=CryptoPurpose.KEY_WRAP,
                implementation="yandex-cloud-kms",
                custody=KeyCustody.REMOTE,
                parameters={"key": self.dek_bytes},
            ),
        )

    # ....................... #

    async def generate_data_key(self, key_ref: KeyRef) -> DataKey:
        generated = await self.client.generate_data_key(
            key_ref.key_id,
            algorithm=_ALGORITHMS[self.dek_bytes],
        )

        return DataKey(
            plaintext=generated.plaintext,
            wrapped=generated.ciphertext,
            key_id=key_ref.key_id,
            # Yandex Cloud reports the wrapping version, so it rides along for
            # observability (like a Vault ``vault:vN:`` token). Nothing depends on it:
            # ``Decrypt`` reads the version from the ciphertext, so rotation stays
            # transparent and ``unwrap_data_key`` ignores it.
            key_version=generated.version_id,
        )

    # ....................... #

    async def unwrap_data_key(self, *, wrapped: bytes, key_ref: KeyRef) -> bytes:
        return await self.client.decrypt(key_ref.key_id, wrapped)
