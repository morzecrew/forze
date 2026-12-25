"""AWS KMS tenant provisioner — create a tenant's per-tenant CMK on onboarding.

The encryption analog of the object-storage / DB-schema tenant provisioners: for a
per-tenant BYOK deployment, each tenant's data is wrapped under that tenant's *own*
CMK — which has to exist before the first encrypt. This provisioner creates it on
``provision`` so the higher isolation tiers are operationally real rather than
assuming hand-provisioned keys.

It derives the key from the **same** directory the keyring resolves through, so the
provisioned key and the encrypt-path key can never drift.

KMS mints a CMK id itself, so the only caller-chosen name a directory can address a
tenant's key by is an **alias**: the directory must resolve a tenant to
``alias/<something>`` (e.g. ``TenantTemplateKeyDirectory(template="alias/tenant-{tenant_id}")``),
and ``provision`` creates the CMK and points that alias at it.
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

from ..kernel.client import AwsKmsClientPort

# ----------------------- #

_ALIAS_PREFIX = "alias/"

_MIN_PENDING_WINDOW_DAYS = 7
_MAX_PENDING_WINDOW_DAYS = 30

logger = get_logger("forze_kms.aws.adapters")


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class AwsKmsTenantProvisioner(TenantProvisionerPort):
    """Ensure a tenant's AWS KMS key exists when the tenant is onboarded.

    Pair with the keyring's :class:`KeyDirectoryPort`: ``provision`` resolves the tenant
    to its :class:`KeyRef` — which must be an ``alias/…`` — and creates the CMK behind
    that alias (idempotent: an existing alias is a no-op). Teardown is opt-in via
    ``allow_deletion`` (default off): destroying a tenant's KEK makes every value wrapped
    under it unrecoverable, so it is never done implicitly.
    """

    client: AwsKmsClientPort
    """AWS KMS client."""

    directory: KeyDirectoryPort
    """The keyring's key directory — resolves the tenant to the alias to create."""

    description: str | None = None
    """Optional description stamped on a newly created CMK."""

    allow_deletion: bool = False
    """When ``True``, ``deprovision`` deletes the alias and schedules the CMK for
    deletion (destructive). Default off."""

    pending_window_days: int = _MAX_PENDING_WINDOW_DAYS
    """Waiting period before a scheduled CMK deletion takes effect (KMS allows 7-30 days).
    KMS never deletes a key immediately; the window is the last chance to cancel."""

    retirement_proof: RetirementProof | None = None
    """Proof that the tenant's key may be destroyed (row 23). Required with
    ``allow_deletion=True``; without it construction refuses. A proof returning ``False``
    leaves the key in place and records a pending retirement in the kit's record."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        require_bool_flags(self, "allow_deletion")

        if self.allow_deletion and self.retirement_proof is None:
            raise exc.configuration(
                "AWS KMS tenant deprovision with allow_deletion=True requires a retirement_proof",
                code="core.crypto.retirement_proof_required",
            )

        invalid = validate_retirement_proof(
            self.retirement_proof, allow_deletion=self.allow_deletion
        )

        if invalid is not None:
            raise exc.configuration(
                f"AWS KMS tenant {invalid}",
                code="core.crypto.retirement_proof_invalid",
            )

        if not (_MIN_PENDING_WINDOW_DAYS <= self.pending_window_days <= _MAX_PENDING_WINDOW_DAYS):
            raise exc.configuration(
                f"AWS KMS pending deletion window must be between "
                f"{_MIN_PENDING_WINDOW_DAYS} and {_MAX_PENDING_WINDOW_DAYS} days",
                code="core.crypto.pending_window_invalid",
            )

    # ....................... #

    async def _alias_for(self, tenant: TenantIdentity) -> str:
        key_ref = await self.directory.resolve(tenant)

        if not key_ref.key_id.startswith(_ALIAS_PREFIX):
            raise exc.configuration(
                "AWS KMS provisioning needs the key directory to resolve a tenant to an "
                f"{_ALIAS_PREFIX!r} name (a CMK id is minted by KMS and cannot be chosen); "
                f"got {key_ref.key_id!r}",
                code="core.crypto.key_id_not_an_alias",
            )

        return key_ref.key_id

    # ....................... #

    async def provision(self, tenant: TenantIdentity) -> None:
        alias = await self._alias_for(tenant)
        proof = self.retirement_proof

        if self.allow_deletion and proof is not None and not isinstance(proof, RetirementProof):
            raise exc.configuration(
                "AWS KMS tenant provision requires retirement_proof.before_provision",
                code="core.crypto.retirement_proof_invalid",
            )

        if await self.client.find_key_id_by_alias(alias) is not None:
            return None  # already provisioned

        if self.allow_deletion and proof is not None:
            await proof.before_provision(KeyRef(key_id=alias))

        await self.client.create_key_with_alias(alias, description=self.description)

    # ....................... #

    async def deprovision(self, tenant: TenantIdentity) -> None:
        if not self.allow_deletion:
            return None

        alias = await self._alias_for(tenant)
        proof = self.retirement_proof

        if proof is None:
            raise exc.configuration(
                "AWS KMS tenant deprovision requires a retirement_proof",
                code="core.crypto.retirement_proof_required",
            )

        key_id = await self.client.find_key_id_by_alias(alias)

        if key_id is None:
            await proof(KeyRef(key_id=alias), present=False)
            return None  # already gone

        identity = await self.client.describe_key_identity(key_id)

        if identity is None:
            await proof(KeyRef(key_id=alias), present=False)
            return None

        arn, created = identity
        key_instance = f"aws:{arn}:{created.isoformat()}"

        if not await proof(
            KeyRef(key_id=alias),
            key_instance=key_instance,
            provider_created_at=created,
            present=True,
        ):
            logger.warning(
                "Leaving AWS KMS tenant key in place: no passing retirement record",
                tenant_id=str(tenant.tenant_id),
                key_id=key_id,
            )
            return None

        key_ref = KeyRef(key_id=alias)

        async def _destroy() -> None:
            state = await self.client.describe_key_state(key_id)

            if state not in (None, "PendingDeletion"):
                await self.client.schedule_key_deletion(
                    key_id, pending_window_days=self.pending_window_days
                )
            await self.client.delete_alias(alias)

        await run_retirement_operation(proof, key_ref, _destroy)
