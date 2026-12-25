"""Yandex Cloud KMS tenant provisioner — create a tenant's key on onboarding.

The encryption analog of the object-storage / DB-schema tenant provisioners: for a
per-tenant BYOK deployment, each tenant's data is wrapped under that tenant's *own*
symmetric key — which has to exist before the first encrypt. This provisioner creates
it on ``provision`` so the higher isolation tiers are operationally real rather than
assuming hand-provisioned keys.

It creates the key under the **same** name :class:`~forze_kms.yc.adapters.YcKmsKeyDirectory`
resolves through, so the provisioned key and the encrypt-path key can never drift.
"""

from typing import final

import attrs

from forze.application.contracts.crypto import (
    KeyRef,
    RetirementProof,
    run_retirement_operation,
)
from forze.application.contracts.crypto.retirement import validate_retirement_proof
from forze.application.contracts.tenancy import TenantIdentity, TenantProvisionerPort
from forze.base.exceptions import exc
from forze.base.logging import get_logger
from forze.base.validators import require_bool_flags

from ..kernel.client import YcKmsClientPort
from .key_directory import YcKmsKeyDirectory

# ----------------------- #

logger = get_logger("forze_kms.yc.adapters")


def yc_retirement_key_id(folder_id: str, name: str) -> str:
    """The folder-scoped retirement identity for a YC KMS key name."""

    return f"yc:{folder_id}:{name}"


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class YcKmsTenantProvisioner(TenantProvisionerPort):
    """Ensure a tenant's Yandex Cloud KMS key exists when the tenant is onboarded.

    Pair with the keyring's :class:`YcKmsKeyDirectory`: ``provision`` creates the key the
    directory looks up (idempotent — an existing name is a no-op). Teardown is opt-in via
    ``allow_deletion`` (default off): deleting a tenant's KEK makes every value wrapped
    under it unrecoverable, so it is never done implicitly.
    """

    client: YcKmsClientPort
    """Yandex Cloud KMS client."""

    directory: YcKmsKeyDirectory
    """The keyring's key directory — supplies the folder and the tenant's key name."""

    algorithm: str = "AES_256"
    """Default algorithm for a newly created key (``AES_256`` / ``AES_128``)."""

    description: str | None = None
    """Optional description stamped on a newly created key."""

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
                "YC KMS tenant deprovision with allow_deletion=True requires a retirement_proof",
                code="core.crypto.retirement_proof_required",
            )

        invalid = validate_retirement_proof(
            self.retirement_proof, allow_deletion=self.allow_deletion
        )

        if invalid is not None:
            raise exc.configuration(
                f"YC KMS tenant {invalid}",
                code="core.crypto.retirement_proof_invalid",
            )

    # ....................... #

    async def provision(self, tenant: TenantIdentity) -> None:
        folder_id = self.directory.folder_id
        name = self.directory.key_name_for(tenant)
        key_ref = KeyRef(key_id=yc_retirement_key_id(folder_id, name))
        proof = self.retirement_proof

        if self.allow_deletion and proof is not None and not isinstance(proof, RetirementProof):
            raise exc.configuration(
                "YC KMS tenant provision requires retirement_proof.before_provision",
                code="core.crypto.retirement_proof_invalid",
            )

        if await self.client.find_key_id_by_name(folder_id, name) is not None:
            return None  # already provisioned

        if self.allow_deletion and proof is not None:
            await proof.before_provision(key_ref)

        await self.client.create_key(
            folder_id,
            name,
            algorithm=self.algorithm,
            description=self.description,
        )

    # ....................... #

    async def deprovision(self, tenant: TenantIdentity) -> None:
        if not self.allow_deletion:
            return None

        folder_id = self.directory.folder_id
        name = self.directory.key_name_for(tenant)
        key_ref = KeyRef(key_id=yc_retirement_key_id(folder_id, name))
        proof = self.retirement_proof

        if proof is None:
            raise exc.configuration(
                "YC KMS tenant deprovision requires a retirement_proof",
                code="core.crypto.retirement_proof_required",
            )

        identity = await self.client.find_key_identity(folder_id, name)

        if identity is None:
            await proof(key_ref, present=False)
            return None  # already gone

        key_id, created = identity
        key_instance = f"yc:{key_id}"

        if not await proof(
            key_ref,
            key_instance=key_instance,
            provider_created_at=created,
            present=True,
        ):
            logger.warning(
                "Leaving YC KMS tenant key in place: no passing retirement record",
                tenant_id=str(tenant.tenant_id),
                key_id=key_id,
            )
            return None

        async def _destroy() -> None:
            await self.client.delete_key(key_id)

        await run_retirement_operation(proof, key_ref, _destroy)
