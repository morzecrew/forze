"""Vault Transit tenant provisioner — create a tenant's per-tenant key on onboarding.

The encryption analog of the object-storage / DB-schema tenant provisioners: for a
per-tenant BYOK deployment (a :class:`~forze.application.contracts.crypto.TenantTemplateKeyDirectory`
or any per-tenant :class:`~forze.application.contracts.crypto.KeyDirectoryPort`), each tenant's
data is wrapped under that tenant's *own* Transit key — which has to exist before the first
encrypt. This provisioner creates it on ``provision`` so the higher tiers are operationally
real rather than assuming hand-provisioned keys.

It derives the key name from the **same** directory the keyring resolves through, so the
provisioned key and the encrypt-path key can never drift. Default ``key_type`` is
``aes256-gcm96`` (data-key generation / envelope encryption); use ``rsa-2048`` /
``ecdsa-p256`` for a per-tenant signing key.
"""

from typing import Literal, final, get_args

import attrs

from forze.application.contracts.crypto import (
    KeyDirectoryPort,
    KeyRef,
    RetirementProof,
    run_retirement_operation,
)
from forze.application.contracts.crypto.retirement import validate_retirement_proof
from forze.application.contracts.tenancy import TenantIdentity, TenantProvisionerPort
from forze.base.exceptions import exc
from forze.base.logging import get_logger
from forze.base.validators import require_bool_flags

from ..kernel.client import VaultClientPort

# ----------------------- #

VaultTransitKeyType = Literal[
    # Symmetric — support ``generate_data_key`` (envelope encryption / the KMS path).
    "aes256-gcm96",
    "chacha20-poly1305",
    # Asymmetric — signing keys (per-tenant JWT/BYOK signing).
    "rsa-2048",
    "rsa-3072",
    "rsa-4096",
    "ecdsa-p256",
    "ecdsa-p384",
    "ecdsa-p521",
    "ed25519",
]
"""Vault Transit key types Forze provisions: those ``hvac`` creates. Symmetric types back
data-key generation; asymmetric types back signing."""

logger = get_logger("forze_vault.adapters")


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class VaultTransitTenantProvisioner(TenantProvisionerPort):
    """Ensure a tenant's Vault Transit key exists when the tenant is onboarded.

    Pair with the keyring's :class:`KeyDirectoryPort`: ``provision`` resolves the tenant to
    its :class:`KeyRef` and creates that Transit key (idempotent — a re-provision is a no-op).
    Teardown is opt-in via ``allow_deletion`` (default off): deleting a tenant's key makes
    every value wrapped under it unrecoverable, so it is never done implicitly.
    """

    client: VaultClientPort
    """Vault client (Transit mount configured on its config)."""

    directory: KeyDirectoryPort
    """The keyring's key directory — resolves the tenant to the key name to create."""

    key_type: VaultTransitKeyType = "aes256-gcm96"
    """Vault Transit key type. ``aes256-gcm96`` (default) for data-key generation /
    envelope encryption; ``rsa-2048`` / ``ecdsa-p256`` for a per-tenant signing key."""

    allow_deletion: bool = False
    """When ``True``, ``deprovision`` deletes the tenant's key (destructive). Default off."""

    retirement_proof: RetirementProof | None = None
    """Proof that the tenant's key may be destroyed (row 23). Required with
    ``allow_deletion=True``; without it construction refuses."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        require_bool_flags(self, "allow_deletion")

        if self.allow_deletion and self.retirement_proof is None:
            raise exc.configuration(
                "Vault tenant deprovision with allow_deletion=True requires a retirement_proof",
                code="core.crypto.retirement_proof_required",
            )

        invalid = validate_retirement_proof(
            self.retirement_proof, allow_deletion=self.allow_deletion
        )

        if invalid is not None:
            raise exc.configuration(
                f"Vault tenant {invalid}",
                code="core.crypto.retirement_proof_invalid",
            )

        if self.key_type not in get_args(VaultTransitKeyType):
            raise exc.configuration(
                f"VaultTransitTenantProvisioner supports {list(get_args(VaultTransitKeyType))}, "
                f"got {self.key_type!r}.",
            )

    # ....................... #

    async def provision(self, tenant: TenantIdentity) -> None:
        key_ref = await self.directory.resolve(tenant)
        proof = self.retirement_proof

        if self.allow_deletion and proof is not None and not isinstance(proof, RetirementProof):
            raise exc.configuration(
                "Vault tenant provision requires retirement_proof.before_provision",
                code="core.crypto.retirement_proof_invalid",
            )

        # An existing key is a no-op retry even under a provision fence; the fence
        # guards creation, not returning an already-provisioned tenant.
        if await self.client.transit_read_key_metadata(key_ref.key_id) is not None:
            return None

        if self.allow_deletion and proof is not None:
            await proof.before_provision(key_ref)

        await self.client.transit_create_key(key_ref.key_id, key_type=self.key_type)

    # ....................... #

    async def deprovision(self, tenant: TenantIdentity) -> None:
        if not self.allow_deletion:
            return None

        key_ref = await self.directory.resolve(tenant)

        proof = self.retirement_proof

        if proof is None:
            raise exc.configuration(
                "Vault tenant deprovision requires a retirement_proof",
                code="core.crypto.retirement_proof_required",
            )

        metadata = await self.client.transit_read_key_metadata(key_ref.key_id)

        if metadata is None:
            await proof(KeyRef(key_id=key_ref.key_id), present=False)
            return None

        versions = ",".join(str(version) for version, _ in sorted(metadata.versions))
        key_instance = f"vault:{metadata.creation_time.isoformat()}:{versions}"
        created_at = max((metadata.creation_time, *(created for _, created in metadata.versions)))

        if not await proof(
            KeyRef(key_id=key_ref.key_id),
            key_instance=key_instance,
            provider_created_at=created_at,
            present=True,
        ):
            logger.warning(
                "Leaving Vault tenant key in place: no passing retirement record",
                tenant_id=str(tenant.tenant_id),
                key_id=key_ref.key_id,
            )
            return None

        async def _destroy() -> None:
            current = await self.client.transit_read_key_metadata(key_ref.key_id)

            if current is None:
                return

            current_versions = ",".join(str(version) for version, _ in sorted(current.versions))
            current_instance = f"vault:{current.creation_time.isoformat()}:{current_versions}"

            if current_instance != key_instance:
                raise exc.precondition(
                    "Vault transit key changed after retirement approval; refusing to "
                    "delete a successor instance",
                    code="core.crypto.retirement_instance_changed",
                )

            await self.client.transit_delete_key(key_ref.key_id)

        await run_retirement_operation(proof, KeyRef(key_id=key_ref.key_id), _destroy)
