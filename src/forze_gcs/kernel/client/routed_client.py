"""GCS client that resolves GCP credentials per tenant via :class:`~forze.application.contracts.secrets.SecretsPort`."""

from collections.abc import AsyncGenerator, Callable, Mapping
from contextlib import asynccontextmanager
from typing import cast, final
from uuid import UUID

import attrs
from gcloud.aio.storage import Storage
from pydantic import BaseModel

from forze.application.contracts.secrets import SecretRef, SecretsPort
from forze.application.contracts.transport import DEFAULT_TRANSPORT_GUARD, TransportLeg
from forze.application.execution import WiringFinding
from forze.application.integrations.storage import RoutedObjectStorageClientBase
from forze.base.validators import require_bool_flags

from .. import transport
from .client import INSECURE_EMULATOR_FINDING, GCSClient, emulator_root
from .port import GCSClientPort
from .routing_credentials import (
    GCSRoutingCredentials,
    credential_file_for_init,
    routing_fingerprint,
)
from .value_objects import GCSConfig

# ----------------------- #


@final
@attrs.define(slots=True, kw_only=True)
class RoutedGCSClient(RoutedObjectStorageClientBase[GCSClient], GCSClientPort):
    """Routes each operation to a lazily created :class:`GCSClient` for the current tenant.

    Credentials are JSON secrets (see :class:`GCSRoutingCredentials`) resolved via
    :func:`~forze.application.contracts.secrets.resolve_structured`.

    Register under :data:`~forze_gcs.execution.deps.GCSClientDepKey` and use
    :func:`~forze.application.execution.lifecycle.builtin.routed_client_lifecycle_step` for startup/shutdown.
    """

    secrets: SecretsPort
    secret_ref_for_tenant: Callable[[UUID], SecretRef] | Mapping[UUID, SecretRef]
    tenant_provider: Callable[[], UUID | None]
    client_config: GCSConfig | None = None
    max_cached_tenants: int = 100
    allow_insecure_emulator: bool = attrs.field(default=False, on_setattr=attrs.setters.frozen)
    """Passed to each tenant's :class:`GCSClient`: reach a non-loopback
    ``STORAGE_EMULATOR_HOST`` as an emulator. A finding a production posture refuses
    (:meth:`posture_findings`)."""
    creds_type: type[BaseModel] = attrs.field(default=GCSRoutingCredentials, init=False)
    backend: str = attrs.field(default="GCS", init=False)
    credential_file_prefix: str = attrs.field(default="forze-gcs-", init=False)
    tenant_required_message: str = attrs.field(
        default="Tenant ID is required for routed GCS access",
        init=False,
    )

    def __attrs_post_init__(self) -> None:
        super().__attrs_post_init__()

        require_bool_flags(self, "allow_insecure_emulator")

    # ....................... #

    def credential_fingerprint(self, creds: BaseModel) -> str:
        return routing_fingerprint(cast(GCSRoutingCredentials, creds))

    def transport_leg(self, creds: BaseModel) -> TransportLeg:
        # The tenant's client logs the insecure emulator when it is built.
        api_root, api_is_dev = emulator_root(
            allow_insecure=self.allow_insecure_emulator, warn=False
        )

        guard = self.transport_guard or DEFAULT_TRANSPORT_GUARD

        return transport.leg(
            api_root,
            api_is_dev=api_is_dev,
            target=self.leg_target,
            policy=guard.policy_for(self.leg_target),
        )

    async def initialize_client(
        self,
        tenant_id: UUID,
        creds: GCSRoutingCredentials,
    ) -> GCSClient:
        client = GCSClient(allow_insecure_emulator=self.allow_insecure_emulator)
        credential_path = credential_file_for_init(
            creds,
            prefix=self.credential_file_prefix,
        )

        # A refused client never takes the key file over, so it is removed here.
        try:
            await client.initialize(
                creds.project_id,
                service_file=credential_path.path,
                service_file_owned=credential_path.owned,
                config=self.client_config,
                transport_guard=self.transport_guard,
                transport_target=self.leg_target,
            )

        except BaseException:
            credential_path.release()
            raise

        return client

    # ....................... #

    def posture_findings(self) -> tuple[WiringFinding, ...]:
        """The tenant clients' :data:`~.client.INSECURE_EMULATOR_FINDING` when
        :attr:`allow_insecure_emulator` is set."""

        return (INSECURE_EMULATOR_FINDING,) if self.allow_insecure_emulator else ()

    @asynccontextmanager
    async def client(self) -> AsyncGenerator[Storage]:
        inner = await self._get_client()

        async with inner.client() as storage:
            yield storage
