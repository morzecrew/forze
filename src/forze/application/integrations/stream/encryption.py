"""Application-layer encrypting decorator for direct stream appends.

Wraps any :class:`StreamCommandPort` so an ``encryption="end_to_end"`` :class:`StreamSpec`
seals each appended payload into a one-key envelope (shared messaging-plane domain) before
it reaches the backend. The stream codec forwards the wrapper opaquely and a consumer
decrypts it from the ``event_id``/``tenant`` headers — the same path the outbox relay uses.
"""

from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import cast, final

import attrs

from forze.application.contracts.crypto import BytesCipherPort
from forze.application.contracts.stream import StreamAppend, StreamCommandPort, StreamSpec
from forze.application.contracts.tenancy import TenantProviderPort
from forze.application.integrations.crypto import (
    MESSAGE_PAYLOAD_DOMAIN,
    seal_message_payload,
)
from forze.base.exceptions import exc

# ----------------------- #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class EncryptingStreamCommand[M](StreamCommandPort[M]):
    """Seals each payload before delegating to the wrapped stream command."""

    inner: StreamCommandPort[M]
    spec: StreamSpec[M]
    cipher: BytesCipherPort = attrs.field(repr=False)
    tenant_provider: TenantProviderPort

    # ....................... #

    async def append(
        self,
        stream: str,
        payload: M,
        *,
        type: str | None = None,
        key: str | None = None,
        timestamp: datetime | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> str:
        wrapper, sealed_headers = await self._seal(payload, headers)
        return await self.inner.append(
            stream,
            wrapper,
            type=type,
            key=key,
            timestamp=timestamp,
            headers=sealed_headers,
        )

    # ....................... #

    async def append_many(self, items: Sequence[StreamAppend[M]]) -> list[str]:
        """Seal every payload, then hand the batch to the wrapped command in one call.

        The batch keeps the wrapped command's round trips, and how that command fails
        once it has the batch. A payload that cannot be sealed fails the call before the
        wrapped command is called, so nothing is appended, not even the items before it.
        """

        sealed: list[StreamAppend[M]] = []

        for item in items:
            wrapper, sealed_headers = await self._seal(item.payload, item.headers)
            sealed.append(attrs.evolve(item, payload=wrapper, headers=sealed_headers))

        return await self.inner.append_many(sealed)

    # ....................... #

    async def _seal(
        self, payload: M, headers: Mapping[str, str] | None
    ) -> tuple[M, Mapping[str, str]]:
        tenant = self.tenant_provider()
        wrapper, sealed_headers = await seal_message_payload(
            self.cipher,
            self.spec.codec,
            payload,
            domain=MESSAGE_PAYLOAD_DOMAIN,
            tenant_id=None if tenant is None else tenant.tenant_id,
            headers=headers,
        )
        return cast(M, wrapper), sealed_headers


# ....................... #


def encrypting_stream_command[M](
    inner: StreamCommandPort[M],
    spec: StreamSpec[M],
    *,
    cipher: BytesCipherPort | None,
    tenant_provider: TenantProviderPort,
) -> StreamCommandPort[M]:
    """Wrap *inner* with payload encryption when *spec* declares it; else return it as-is.

    Fail-closed: a route that declares ``encryption`` but resolves no keyring raises rather
    than silently appending plaintext.
    """

    if not spec.encrypts:
        return inner

    if cipher is None:
        raise exc.configuration(
            f"Stream route {spec.name!r} declares encryption but no keyring is wired to "
            "seal its payloads. Register a CryptoDepsModule or set encryption='none'.",
            code="core.stream.encryption_wiring",
        )

    return EncryptingStreamCommand(
        inner=inner, spec=spec, cipher=cipher, tenant_provider=tenant_provider
    )
