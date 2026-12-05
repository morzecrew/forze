"""In-memory key manager stub for tests and local development.

.. danger::

   :class:`MockKeyManagement` is **test/dev only**. It derives key-encryption
   keys deterministically from public identifiers, so it provides no real
   confidentiality — never wire it in production. A production deployment uses a
   real key backend (a KMS / HSM / Vault transit engine). Under a production
   posture (:class:`~forze.application.execution.ProductionPosture`) it refuses the
   boot, named ``key_management:mock``. :class:`MockDeterministicFieldCipher` is the same:
   a deterministic cipher under a fixed, published root, named ``deterministic_cipher:mock``.

The *cipher* is not mocked: the real :class:`~forze.base.crypto.AesGcmAead`
(or another :class:`~forze.base.crypto.Aead`) is wired alongside this, so only
the key backend is a test double. That keeps the local crypto path faithful
while needing zero infrastructure.
"""

from __future__ import annotations

import hashlib
from collections.abc import Iterable
from typing import TYPE_CHECKING, final

import attrs

from forze.application.contracts.crypto import DataKey, KeyRef
from forze.application.execution import WiringFinding
from forze.application.integrations.crypto import DeterministicFieldCipher
from forze.base.exceptions import exc
from forze.base.primitives import secure_random_bytes

# ----------------------- #

_DEK_SIZE = 32  # 256-bit data keys (matches AES-256-GCM)

_MOCK_DETERMINISTIC_ROOT = b"mock-deterministic-root-secret!!"
"""Published in this source, so anyone can derive the keys it protects."""

if TYPE_CHECKING:
    from forze.application.contracts.crypto import DeterministicFieldCipherPort
    from forze.application.contracts.tenancy import TenantIdentity


# ....................... #


@final
@attrs.define(slots=True, frozen=True)
class MockKeyManagement:
    """Deterministic in-memory key manager. **Test/dev only** — never production.

    Key-encryption keys are derived from the public :class:`KeyRef` (so wrapping
    is reversible without stored state and survives serialization), which is
    exactly why it is insecure. Data keys themselves are random per call.
    """

    def posture_findings(self) -> tuple[WiringFinding, ...]:
        """One finding, so a production posture refuses the boot unless an ``Exempt`` names
        ``key_management:mock``.

        Reported from the registered provider, so it is found however the backend is wired:
        through :class:`~forze_mock.execution.MockDepsModule`, through
        :class:`~forze.application.execution.CryptoDepsModule`, or as built ``Deps``. A real
        key backend registered over the mock module's fallback displaces it, and with it the
        finding.
        """

        return (
            WiringFinding(
                source="forze_mock",
                target="key_management:mock",
                rule="is MockKeyManagement, a test-only key backend",
            ),
        )

    # ....................... #

    def _kek(self, key_ref: KeyRef) -> bytes:
        version = key_ref.version or "v1"
        material = f"mock-kek|{key_ref.key_id}|{version}".encode()
        return hashlib.sha256(material).digest()

    # ....................... #
    # The synchronous surface (SyncKeyManagementPort) is the real implementation:
    # key derivation here is pure computation, which is exactly what lets the
    # keyring fill its cache inline for mock-backed field encryption. The async
    # port methods delegate.

    def generate_data_key_sync(self, key_ref: KeyRef) -> DataKey:
        version = key_ref.version or "v1"
        plaintext = secure_random_bytes(_DEK_SIZE)
        kek = self._kek(key_ref)
        wrapped = bytes(d ^ k for d, k in zip(plaintext, kek, strict=False))
        return DataKey(
            plaintext=plaintext,
            wrapped=wrapped,
            key_id=key_ref.key_id,
            key_version=version,
        )

    # ....................... #

    def unwrap_data_key_sync(
        self,
        *,
        wrapped: bytes,
        key_ref: KeyRef,
    ) -> bytes:
        if len(wrapped) != _DEK_SIZE:
            raise exc.validation(
                "Wrapped data key has unexpected length",
                code="core.crypto.wrapped_key_invalid",
                details={"length": len(wrapped), "expected": _DEK_SIZE},
            )

        kek = self._kek(key_ref)
        return bytes(w ^ k for w, k in zip(wrapped, kek, strict=False))

    # ....................... #

    async def generate_data_key(self, key_ref: KeyRef) -> DataKey:
        return self.generate_data_key_sync(key_ref)

    # ....................... #

    async def unwrap_data_key(
        self,
        *,
        wrapped: bytes,
        key_ref: KeyRef,
    ) -> bytes:
        return self.unwrap_data_key_sync(wrapped=wrapped, key_ref=key_ref)


# ....................... #


@final
@attrs.define(slots=True)
class MockDeterministicFieldCipher:
    """A deterministic field cipher under a fixed, published root. **Test/dev only.**

    The cipher is the real :class:`~forze.application.integrations.crypto.DeterministicFieldCipher`;
    only its root is a constant, which is what makes equality-searchable fields work with no
    configuration and protects nothing.
    """

    _cipher: DeterministicFieldCipher = attrs.field(
        factory=lambda: DeterministicFieldCipher(root=_MOCK_DETERMINISTIC_ROOT),
        init=False,
        repr=False,
    )

    # ....................... #

    def posture_findings(self) -> tuple[WiringFinding, ...]:
        """One finding, so a production posture refuses the boot unless an ``Exempt`` names
        ``deterministic_cipher:mock``.

        Reported from the registered provider, so it is found however the cipher is wired. A
        real deterministic root registered over the mock module's fallback
        (``CryptoDepsModule(deterministic_root=...)``) displaces it, and with it the finding.
        """

        return (
            WiringFinding(
                source="forze_mock",
                target="deterministic_cipher:mock",
                rule="is MockDeterministicFieldCipher, under a published root",
            ),
        )

    # ....................... #

    def encrypt(
        self,
        *,
        tenant: TenantIdentity | None,
        field: str,
        plaintext: bytes,
    ) -> bytes:
        return self._cipher.encrypt(tenant=tenant, field=field, plaintext=plaintext)

    def decrypt(
        self,
        *,
        tenant: TenantIdentity | None,
        field: str,
        ciphertext: bytes,
    ) -> bytes:
        return self._cipher.decrypt(tenant=tenant, field=field, ciphertext=ciphertext)

    def search_variants(
        self,
        *,
        tenant: TenantIdentity | None,
        field: str,
        plaintext: bytes,
    ) -> tuple[bytes, ...]:
        return self._cipher.search_variants(tenant=tenant, field=field, plaintext=plaintext)

    def freeze_decryptor(
        self,
        tenant: TenantIdentity | None,
        fields: Iterable[str],
    ) -> DeterministicFieldCipherPort:
        return self._cipher.freeze_decryptor(tenant, fields)
