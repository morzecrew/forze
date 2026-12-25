from __future__ import annotations

from forze_kms.gcp._compat import require_kms_gcp

require_kms_gcp()

# ....................... #

import asyncio
from collections.abc import AsyncGenerator, Sequence
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from ipaddress import ip_address
from typing import Any, Final, final
from urllib.parse import urlsplit

import attrs
import grpc
from google.api_core.client_options import ClientOptions
from google.api_core.exceptions import AlreadyExists, FailedPrecondition, NotFound
from google.auth.credentials import Credentials
from google.cloud.kms_v1.services.key_management_service import (
    KeyManagementServiceAsyncClient,
)
from google.cloud.kms_v1.services.key_management_service.transports import (
    KeyManagementServiceGrpcAsyncIOTransport,
)
from google.cloud.kms_v1.types import CryptoKey

from forze.application.contracts.transport import (
    DEFAULT_TRANSPORT_GUARD,
    TransportGuard,
    TransportLeg,
)
from forze.application.execution import WiringFinding
from forze.base.exceptions import exc
from forze.base.validators import require_bool_flags

from .._logger import logger
from ..transport import leg as transport_leg
from .errors import _is_dead_key_version, exc_interceptor
from .port import GcpKmsClientPort
from .value_objects import GcpKmsConfig

# ----------------------- #

# gRPC ignores the standard ``NO_PROXY``; this channel option makes a plaintext
# emulator connection bypass an ambient ``http_proxy`` instead of being routed
# through it (which fails against a local emulator).
_EMULATOR_CHANNEL_OPTS = [("grpc.enable_http_proxy", 0)]

INSECURE_EMULATOR_FINDING: Final = WiringFinding(
    source="forze_kms",
    target="gcp_kms_client",
    rule="reaches an emulator on another host without TLS or credentials",
)
"""What a client constructed with ``allow_insecure_emulator=True`` reports, so a production
posture refuses it unless an ``Exempt`` names ``gcp_kms_client``."""

# ....................... #


def _is_local_endpoint(endpoint: str) -> bool:
    """Whether a gRPC *endpoint* stays on this machine: a ``unix:`` socket or a loopback host.

    A name counts only when it is literally ``localhost``; what another name resolves to is
    not something a config can know.
    """

    if endpoint.startswith("unix:"):
        return True

    try:
        host = urlsplit(f"//{endpoint}").hostname or ""

        return host == "localhost" or ip_address(host).is_loopback

    except ValueError:
        return False


# ....................... #


@final
@attrs.define(slots=True)
class GcpKmsClient(GcpKmsClientPort):
    """Async GCP KMS client over ``google-cloud-kms``.

    :meth:`initialize` builds one long-lived async client that every operation
    reuses until :meth:`close`. Against real GCP, or any other *endpoint*, it uses
    the secure transport and application-default (or injected) credentials. Only a
    loopback or ``unix:`` endpoint, or one named an emulator by
    :attr:`allow_insecure_emulator`, gets an insecure gRPC channel.
    """

    allow_insecure_emulator: bool = attrs.field(
        default=False, kw_only=True, on_setattr=attrs.setters.frozen
    )
    """Treat a non-loopback ``endpoint`` as a plaintext emulator: no TLS and no
    credentials, with a warning at startup, and a finding a production posture refuses
    (:meth:`posture_findings`). A loopback or ``unix:`` endpoint is always treated that
    way; any other endpoint gets TLS and credentials unless this is set. Meant for an
    emulator on another host, such as a compose service."""

    __client: KeyManagementServiceAsyncClient | None = attrs.field(default=None, init=False)
    __leg: TransportLeg | None = attrs.field(default=None, init=False)
    """The leg admitted when the client opened; a guard a later call brings judges it again."""
    __guard: TransportGuard = attrs.field(default=DEFAULT_TRANSPORT_GUARD, init=False)
    """The guard holding the open client's admitted leg."""
    __channel: grpc.aio.Channel | None = attrs.field(default=None, init=False)
    """The insecure channel opened for an emulator endpoint (owned here, closed on
    :meth:`close`). ``None`` for the real-GCP path, where the client owns its
    transport."""

    __request_timeout: float | None = attrs.field(default=None, init=False)
    __init_lock: asyncio.Lock = attrs.field(factory=asyncio.Lock, init=False)

    # ....................... #

    def __attrs_post_init__(self) -> None:
        require_bool_flags(self, "allow_insecure_emulator")

    # ....................... #
    # Lifecycle

    async def initialize(
        self,
        *,
        endpoint: str | None = None,
        credentials: Credentials | None = None,
        config: GcpKmsConfig | None = None,
        transport_guard: TransportGuard | None = None,
        transport_target: str = "forze_kms:GcpKmsClient",
    ) -> None:
        """Open the long-lived async KMS client.

        Opens nothing if already initialized. *endpoint* (``host:port``) overrides the
        service address; ``None`` targets real GCP. A loopback or ``unix:``
        endpoint is a plaintext emulator (insecure gRPC, no credentials), and so
        is any other one when :attr:`allow_insecure_emulator` is set, with a
        warning. Every other endpoint keeps TLS and credentials.
        *credentials* is an optional ``google.auth`` credentials object
        (``None`` = application-default); it is ignored on the emulator path.

        :param transport_guard: The guard the leg is admitted with before anything connects;
            ``None`` reports and never refuses. On an open client it judges the
            leg the client opened, and the call raises where it refuses that leg.
        :param transport_target: The target the leg is judged under.
        :raises CoreException: ``configuration``, code ``core.transport.refused``, when the
            guard refuses the leg.
        """

        async with self.__init_lock:
            if self.__client is not None:
                # Opened by an earlier call: a guard this one brings judges the open leg too.
                if transport_guard is not None and self.__leg is not None:
                    leg = attrs.evolve(self.__leg, target=transport_target)
                    previous = self.__guard

                    with previous.changing(transport_guard):
                        transport_guard.check(leg)

                        if transport_guard is not previous:
                            previous.forget(id(self))

                        transport_guard.admit(leg, owner=id(self))
                    self.__guard = transport_guard

                return

            cfg = config if config is not None else GcpKmsConfig()
            self.__request_timeout = cfg.request_timeout

            local = endpoint is not None and _is_local_endpoint(endpoint)
            emulator = endpoint is not None and (local or self.allow_insecure_emulator)
            guard = transport_guard or DEFAULT_TRANSPORT_GUARD
            leg = transport_leg(endpoint, emulator=emulator, target=transport_target)

            try:
                guard.admit(leg, owner=id(self))
                self.__leg, self.__guard = leg, guard
                if endpoint is not None and emulator:
                    if not local:
                        logger.warning(
                            "gcp_kms.insecure_emulator",
                            endpoint=endpoint,
                            detail=(
                                "allow_insecure_emulator is set: the KMS endpoint is reached "
                                "without TLS or credentials; never set it for a real service"
                            ),
                        )

                    channel = grpc.aio.insecure_channel(endpoint, options=_EMULATOR_CHANNEL_OPTS)

                    try:
                        transport = KeyManagementServiceGrpcAsyncIOTransport(channel=channel)
                        client = KeyManagementServiceAsyncClient(transport=transport)

                    # Nothing is published until every piece is built. Otherwise a failure
                    # here would leave the channel behind: `close()` sees no client to tear
                    # down, and the next `initialize()` overwrites the field — orphaning it.
                    except BaseException:
                        await channel.close()
                        self.__request_timeout = None
                        raise

                    self.__channel = channel
                    self.__client = client

                elif endpoint is not None:
                    self.__client = KeyManagementServiceAsyncClient(
                        credentials=credentials,
                        client_options=ClientOptions(api_endpoint=endpoint),
                    )

                else:
                    self.__client = KeyManagementServiceAsyncClient(credentials=credentials)

            except BaseException:
                guard.forget(id(self))
                raise

            logger.trace("GCP KMS client connected", endpoint=endpoint)

    # ....................... #

    def posture_findings(self) -> tuple[WiringFinding, ...]:
        """:data:`INSECURE_EMULATOR_FINDING` when :attr:`allow_insecure_emulator` is set.

        The flag lives on the client rather than its startup config so a production posture
        sees it when the deps freeze, before anything starts.
        """

        return (INSECURE_EMULATOR_FINDING,) if self.allow_insecure_emulator else ()

    # ....................... #

    async def close(self) -> None:
        """Close the long-lived client (and the emulator channel, if owned)."""

        async with self.__init_lock:
            client = self.__client
            channel = self.__channel
            self.__client = None
            self.__channel = None
            self.__request_timeout = None

            try:
                if channel is not None:
                    await channel.close()

                elif client is not None:
                    # google-cloud-kms's generated transport close() is untyped.
                    await client.transport.close()  # type: ignore[no-untyped-call]

            finally:
                self.__guard.forget(id(self))
                logger.trace("GCP KMS client closed")

    # ....................... #

    def __require_client(self) -> KeyManagementServiceAsyncClient:
        if self.__client is None:
            raise exc.internal("GCP KMS client is not initialized")

        return self.__client

    # ....................... #

    @asynccontextmanager
    async def client(self) -> AsyncGenerator[KeyManagementServiceAsyncClient]:
        """Yield the underlying async KMS client for raw calls (e.g. provisioning)."""

        yield self.__require_client()

    # ....................... #

    def __timeout_kwargs(self) -> dict[str, Any]:
        if self.__request_timeout is None:
            return {}

        return {"timeout": self.__request_timeout}

    # ....................... #

    async def health(self) -> tuple[str, bool]:
        """Report whether the client is initialized (no cheap key-less KMS ping)."""

        try:
            self.__require_client()
            return "ok", True

        except Exception as e:
            logger.debug("GCP KMS health check failed", exc_info=True)
            return str(e), False

    # ....................... #

    @exc_interceptor.coroutine("gcpkms.encrypt")
    async def encrypt(self, key_name: str, plaintext: bytes) -> bytes:
        """Encrypt *plaintext* under CryptoKey *key_name* via ``Encrypt``."""

        c = self.__require_client()
        resp = await c.encrypt(  # pyright: ignore[reportUnknownMemberType]
            name=key_name,
            plaintext=plaintext,
            **self.__timeout_kwargs(),
        )

        return resp.ciphertext

    # ....................... #

    @exc_interceptor.coroutine("gcpkms.decrypt")
    async def decrypt(self, key_name: str, ciphertext: bytes) -> bytes:
        """Decrypt *ciphertext* under CryptoKey *key_name* via ``Decrypt``."""

        c = self.__require_client()
        resp = await c.decrypt(  # pyright: ignore[reportUnknownMemberType]
            name=key_name,
            ciphertext=ciphertext,
            **self.__timeout_kwargs(),
        )

        return resp.plaintext

    # ....................... #
    # Key administration (per-tenant provisioning)

    @exc_interceptor.coroutine("gcpkms.ensure_crypto_key")
    async def ensure_crypto_key(self, parent: str, crypto_key_id: str) -> str:
        """Create a symmetric CryptoKey under *parent*, tolerating an existing one."""

        c = self.__require_client()

        try:
            created = await c.create_crypto_key(  # pyright: ignore[reportUnknownMemberType]
                parent=parent,
                crypto_key_id=crypto_key_id,
                crypto_key=CryptoKey(purpose=CryptoKey.CryptoKeyPurpose.ENCRYPT_DECRYPT),
                **self.__timeout_kwargs(),
            )

        except AlreadyExists:
            return f"{parent}/cryptoKeys/{crypto_key_id}"

        return created.name

    # ....................... #

    @exc_interceptor.coroutine("gcpkms.destroy_crypto_key_versions")
    async def destroy_crypto_key_versions(self, key_name: str, version_names: Sequence[str]) -> int:
        """Schedule the approved *version_names* of *key_name* for destruction."""

        prefix = f"{key_name.rstrip('/')}/cryptoKeyVersions/"

        for version_name in version_names:
            version_id = version_name[len(prefix) :] if version_name.startswith(prefix) else ""

            if not (version_id.isascii() and version_id.isdigit()):
                raise exc.validation(
                    f"GCP KMS version {version_name!r} does not belong to CryptoKey {key_name!r}",
                    details={"key_name": key_name, "version_name": version_name},
                )

        c = self.__require_client()
        destroyed = 0

        for version_name in version_names:
            try:
                await c.destroy_crypto_key_version(  # pyright: ignore[reportUnknownMemberType]
                    name=version_name,
                    **self.__timeout_kwargs(),
                )
            except FailedPrecondition as error:
                if _is_dead_key_version(error):
                    continue
                raise
            destroyed += 1

        return destroyed

    # ....................... #

    @exc_interceptor.coroutine("gcpkms.list_crypto_key_versions")
    async def list_crypto_key_versions(self, key_name: str) -> tuple[tuple[str, datetime], ...]:
        """Return ``(version_name, create_time)`` for every version under *key_name*."""

        c = self.__require_client()

        try:
            versions = await c.list_crypto_key_versions(  # pyright: ignore[reportUnknownMemberType]
                parent=key_name,
                **self.__timeout_kwargs(),
            )

        except NotFound:
            return ()

        result: list[tuple[str, datetime]] = []

        async for version in versions:
            created = version.create_time

            if not isinstance(created, datetime):
                to_datetime = getattr(created, "ToDatetime", None)
                if not callable(to_datetime):
                    raise exc.internal(
                        f"GCP KMS version {version.name!r} has no usable create_time"
                    )
                created = to_datetime(tzinfo=UTC)
            elif created.tzinfo is None:
                created = created.replace(tzinfo=UTC)

            result.append((version.name, created))

        result.sort(key=lambda item: item[0])
        return tuple(result)
