""":class:`~forze.application.contracts.crypto.KeyManagementPort` adapter for Vault Transit.

Implements envelope key management on the Vault Transit secrets engine: the
key-encryption key (the named Transit key) never leaves Vault. ``generate_data_key``
maps to Transit ``datakey/plaintext`` and ``unwrap_data_key`` to ``decrypt``.

:class:`~forze.application.contracts.crypto.KeyRef.key_id` is the Transit key name
(the mount is configured on the client). Wire it with a keyring, e.g.::

    Keyring(
        kms=VaultTransitKeyManagement(client=vault_client),
        aead=AesGcmAead(),
        directory=TenantTemplateKeyDirectory(template="tenant-{tenant_id}", default_key_id="app"),
    )
"""

import re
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

from ..kernel.client import VaultClientPort

# ----------------------- #

_VERSION = re.compile(r"^vault:(v\d+):")
"""Matches the key-version token Vault prefixes onto Transit ciphertext."""


def _parse_version(ciphertext: str) -> str | None:
    match = _VERSION.match(ciphertext)
    return match.group(1) if match is not None else None


# ....................... #


@final
@attrs.define(slots=True)
class VaultTransitKeyManagement:
    """Envelope key management backed by the Vault Transit engine."""

    client: VaultClientPort
    """Vault client (carries the Transit mount in its config)."""

    # ....................... #

    def crypto_evidence(self) -> tuple[CryptoEvidence, ...]:
        """Remote custody. No suite, since the key-encryption algorithm is the provider's and
        nothing here asks the provider for it, and no data-key size, which Transit fixes."""

        return (
            CryptoEvidence(
                component=f"{KeyManagementDepKey.name}.vault",
                purpose=CryptoPurpose.KEY_WRAP,
                implementation="vault-transit",
                custody=KeyCustody.REMOTE,
            ),
        )

    # ....................... #

    async def generate_data_key(self, key_ref: KeyRef) -> DataKey:
        plaintext, ciphertext = await self.client.transit_generate_data_key(
            key_ref.key_id,
        )

        return DataKey(
            plaintext=plaintext,
            wrapped=ciphertext.encode("ascii"),
            key_id=key_ref.key_id,
            key_version=_parse_version(ciphertext),
        )

    # ....................... #

    async def unwrap_data_key(self, *, wrapped: bytes, key_ref: KeyRef) -> bytes:
        try:
            wrapped_token = wrapped.decode("ascii")
        except UnicodeDecodeError as error:
            raise exc.validation(
                "Wrapped data key is not a valid Vault Transit ciphertext token",
                code="core.crypto.wrapped_key_bad_encoding",
            ) from error

        return await self.client.transit_decrypt(key_ref.key_id, wrapped_token)
