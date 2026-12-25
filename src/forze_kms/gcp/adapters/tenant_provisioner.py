"""GCP KMS tenant provisioner — create a tenant's per-tenant CryptoKey on onboarding.

The encryption analog of the object-storage / DB-schema tenant provisioners: for a
per-tenant BYOK deployment, each tenant's data is wrapped under that tenant's *own*
CryptoKey — which has to exist before the first encrypt. This provisioner creates it
on ``provision`` so the higher isolation tiers are operationally real rather than
assuming hand-provisioned keys.

It derives the key from the **same** directory the keyring resolves through, so the
provisioned key and the encrypt-path key can never drift. A CryptoKey id is
caller-chosen, so a template directory addresses a tenant's key directly — e.g.
``TenantTemplateKeyDirectory(template="projects/p/locations/global/keyRings/app/cryptoKeys/tenant-{tenant_id}")``.
The **key ring must already exist**; it is a long-lived, shared resource, not a
per-tenant one.
"""

from typing import final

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

from ..kernel.client import GcpKmsClientPort

# ----------------------- #

_CRYPTO_KEYS = "/cryptoKeys/"

logger = get_logger("forze_kms.gcp.adapters")


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class GcpKmsTenantProvisioner(TenantProvisionerPort):
    """Ensure a tenant's GCP KMS CryptoKey exists when the tenant is onboarded.

    Pair with the keyring's :class:`KeyDirectoryPort`: ``provision`` resolves the tenant
    to its :class:`KeyRef` — a CryptoKey resource name — and creates that key (idempotent:
    an existing key is a no-op, except an existing key with zero versions, which the
    version-list reader cannot distinguish from absent and which is still fenced).
    Teardown is opt-in via ``allow_deletion`` (default off): destroying a tenant's KEK
    makes every value wrapped under it unrecoverable, so it is never done implicitly.
    """

    client: GcpKmsClientPort
    """GCP KMS client."""

    directory: KeyDirectoryPort
    """The keyring's key directory — resolves the tenant to the CryptoKey to create."""

    allow_deletion: bool = False
    """When ``True``, ``deprovision`` schedules every version of the tenant's key for
    destruction (destructive). Default off."""

    retirement_proof: RetirementProof | None = None
    """Proof that the tenant's key may be destroyed (row 23). Required with
    ``allow_deletion=True``; without it construction refuses."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        require_bool_flags(self, "allow_deletion")

        if self.allow_deletion and self.retirement_proof is None:
            raise exc.configuration(
                "GCP KMS tenant deprovision with allow_deletion=True requires a retirement_proof",
                code="core.crypto.retirement_proof_required",
            )

        invalid = validate_retirement_proof(
            self.retirement_proof, allow_deletion=self.allow_deletion
        )

        if invalid is not None:
            raise exc.configuration(
                f"GCP KMS tenant {invalid}",
                code="core.crypto.retirement_proof_invalid",
            )

    # ....................... #

    async def _key_name_for(self, tenant: TenantIdentity) -> str:
        key_ref = await self.directory.resolve(tenant)

        if _CRYPTO_KEYS not in key_ref.key_id:
            raise exc.configuration(
                "GCP KMS provisioning needs the key directory to resolve a tenant to a "
                "CryptoKey resource name (…/keyRings/<ring>/cryptoKeys/<key>); got "
                f"{key_ref.key_id!r}",
                code="core.crypto.key_id_not_a_crypto_key",
            )

        return key_ref.key_id

    # ....................... #

    async def provision(self, tenant: TenantIdentity) -> None:
        key_name = await self._key_name_for(tenant)
        parent, _, crypto_key_id = key_name.partition(_CRYPTO_KEYS)

        proof = self.retirement_proof

        if self.allow_deletion and proof is not None and not isinstance(proof, RetirementProof):
            raise exc.configuration(
                "GCP KMS tenant provision requires retirement_proof.before_provision",
                code="core.crypto.retirement_proof_invalid",
            )

        # An existing key is a no-op retry even under a provision fence; the fence
        # guards creation, not returning an already-provisioned tenant.
        # shortcut: list_crypto_key_versions returns () for both absent and existing
        # zero-version keys, so an existing empty CryptoKey is still fenced/created;
        # upgrade with a describe/get reader when the GCP client exposes one.
        if await self.client.list_crypto_key_versions(key_name):
            return None

        if self.allow_deletion and proof is not None:
            await proof.before_provision(KeyRef(key_id=key_name))

        await self.client.ensure_crypto_key(parent, crypto_key_id)

    # ....................... #

    async def deprovision(self, tenant: TenantIdentity) -> None:
        # Google Cloud KMS cannot delete a CryptoKey — destroying every version is the
        # strongest teardown available, and the (now empty) key resource remains.
        if not self.allow_deletion:
            return None

        key_name = await self._key_name_for(tenant)

        proof = self.retirement_proof

        if proof is None:
            raise exc.configuration(
                "GCP KMS tenant deprovision requires a retirement_proof",
                code="core.crypto.retirement_proof_required",
            )

        versions = await self.client.list_crypto_key_versions(key_name)

        if not versions:
            await proof(KeyRef(key_id=key_name), present=False)
            return None

        approved_versions = tuple(sorted(name for name, _ in versions))
        key_instance = f"gcp:{','.join(approved_versions)}"
        created_at = max(created for _, created in versions)

        if not await proof(
            KeyRef(key_id=key_name),
            key_instance=key_instance,
            provider_created_at=created_at,
            present=True,
        ):
            logger.warning(
                "Leaving GCP KMS tenant key in place: no passing retirement record",
                tenant_id=str(tenant.tenant_id),
                key_id=key_name,
            )
            return None

        key_ref = KeyRef(key_id=key_name)

        async def _destroy() -> None:
            await self.client.destroy_crypto_key_versions(key_name, approved_versions)

        await run_retirement_operation(proof, key_ref, _destroy)
