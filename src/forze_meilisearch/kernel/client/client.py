"""Async Meilisearch client wrapper."""

from forze_meilisearch._compat import require_meilisearch

require_meilisearch()

# ....................... #

import asyncio
from datetime import timedelta
from typing import Any, final

import attrs
from meilisearch_python_sdk import AsyncClient
from meilisearch_python_sdk.models.search import Federation, SearchParams
from pydantic import SecretStr

from forze.application.contracts.transport import (
    DEFAULT_TRANSPORT_GUARD,
    TransportGuard,
    TransportLeg,
)
from forze.base.exceptions import exc
from forze.base.primitives import JsonDict

from .. import transport
from .._logger import logger
from .errors import exc_interceptor
from .port import MeilisearchClientPort
from .value_objects import MeilisearchConfig

# ----------------------- #


@final
@attrs.define(slots=True)
class MeilisearchClient(MeilisearchClientPort):
    """Thin wrapper around :class:`meilisearch_python_sdk.AsyncClient`."""

    __client: AsyncClient | None = attrs.field(default=None, init=False)
    __init_lock: asyncio.Lock = attrs.field(factory=asyncio.Lock, init=False)
    __leg: TransportLeg | None = attrs.field(default=None, init=False)
    """The leg admitted when the client opened; a guard a later call brings judges it again."""
    __ca_file: str | None = attrs.field(default=None, init=False)
    """The policy CA file the open client's context was built with, if any."""
    __guard: TransportGuard = attrs.field(default=DEFAULT_TRANSPORT_GUARD, init=False)
    """The guard holding the open client's admitted leg."""

    # ....................... #

    async def initialize(
        self,
        url: str,
        api_key: str | SecretStr | None = None,
        *,
        config: MeilisearchConfig | None = None,
        transport_guard: TransportGuard | None = None,
        transport_target: str = "forze_meilisearch:MeilisearchClient",
    ) -> None:
        """Build the SDK client, once; later calls build nothing.

        The leg is admitted before the client is built. Where the policy asks for a CA file or a
        TLS 1.3 floor, the client verifies with the policy's context.

        :param url: The server's ``http://`` or ``https://`` URL.
        :param api_key: The API key, if the server requires one.
        :param config: Client configuration.
        :param transport_guard: The guard the leg is admitted with; ``None`` reports and never
            refuses. On an open client it judges the leg the client opened, and the call raises
            where it refuses that leg.
        :param transport_target: The target the leg is judged under.
        :raises CoreException: ``configuration``, code ``core.transport.refused``, when the
            guard refuses the leg.
        """

        async with self.__init_lock:
            if self.__client is not None:
                # Opened by an earlier call: a guard this one brings judges the open leg too.
                if transport_guard is not None and self.__leg is not None:
                    # A probe under this guard trusts its policy's CA file, not the one the open
                    # client's context was built with, so it measures that client only where the
                    # two agree.
                    anchored = transport_guard.policy.ca_file == self.__ca_file
                    leg = attrs.evolve(
                        self.__leg,
                        target=transport_target,
                        accepts_context=self.__leg.accepts_context and anchored,
                    )
                    previous = self.__guard

                    with previous.changing(transport_guard):
                        transport_guard.check(leg)

                        if transport_guard is not previous:
                            previous.forget(id(self))

                        transport_guard.admit(leg, owner=id(self))
                    self.__guard = transport_guard

                return

            guard = transport_guard or DEFAULT_TRANSPORT_GUARD
            leg = transport.leg(url, target=transport_target, policy=guard.policy)

            try:
                guard.admit(leg, owner=id(self))
                self.__leg, self.__ca_file, self.__guard = leg, guard.policy.ca_file, guard
                key: str | None

                key = api_key.get_secret_value() if isinstance(api_key, SecretStr) else api_key

                cfg = config or MeilisearchConfig()
                self.__client = AsyncClient(
                    url,
                    key,
                    timeout=int(cfg.timeout.total_seconds()),
                    verify=transport.verify(guard.policy),
                )

            except BaseException:
                guard.forget(id(self))
                self.__leg, self.__ca_file = None, None
                self.__guard = DEFAULT_TRANSPORT_GUARD
                raise

            logger.trace("Meilisearch client connected", url=url)

    # ....................... #

    def _require_client(self) -> AsyncClient:
        if self.__client is None:
            from forze.base.exceptions import exc

            raise exc.internal("MeilisearchClient is not initialized.")

        return self.__client

    # ....................... #

    @exc_interceptor.coroutine("meilisearch.aclose")  # type: ignore[untyped-decorator]
    async def aclose(self) -> None:
        if self.__client is not None:
            try:
                await self.__client.aclose()

            finally:
                self.__client = None
                self.__guard.forget(id(self))
                self.__leg, self.__ca_file = None, None
                self.__guard = DEFAULT_TRANSPORT_GUARD
                logger.trace("Meilisearch client closed")

    # ....................... #

    async def close(self) -> None:
        """Alias for :meth:`aclose` (the standard ``close()`` disposal contract)."""

        async with self.__init_lock:
            await self.aclose()

    # ....................... #

    async def health(self) -> tuple[str, bool]:
        """Check Meilisearch availability.

        :returns: A pair ``(message, ok)``. ``ok`` is ``True`` when the server
            reports the ``available`` status. Never raises.
        """

        try:
            client = self._require_client()
            result = await client.health()
            status = str(getattr(result, "status", "")).lower()
            return status or "unknown", status == "available"

        except Exception as e:
            return str(e) or "Meilisearch health check failed", False

    # ....................... #

    def index(self, uid: str) -> Any:
        return self._require_client().index(uid)

    # ....................... #

    @exc_interceptor.coroutine("meilisearch.get_or_create_index")  # type: ignore[untyped-decorator]
    async def get_or_create_index(
        self,
        uid: str,
        *,
        primary_key: str | None = None,
    ) -> Any:
        client = self._require_client()
        return await client.get_or_create_index(uid, primary_key=primary_key)

    # ....................... #

    @exc_interceptor.coroutine("meilisearch.multi_search")  # type: ignore[untyped-decorator]
    async def multi_search(
        self,
        queries: list[SearchParams],
        *,
        federation: JsonDict | None = None,
    ) -> Any:
        client = self._require_client()

        fed_model: Federation | None = None

        if federation is not None:
            fed_model = Federation(
                offset=int(federation.get("offset", 0)),
                limit=int(federation.get("limit", 20)),
            )

        return await client.multi_search(queries, federation=fed_model)  # type: ignore[return-value]

    # ....................... #

    @exc_interceptor.coroutine("meilisearch.wait_for_task")  # type: ignore[untyped-decorator]
    async def wait_for_task(
        self,
        task_uid: int,
        *,
        timeout: timedelta | None = None,
    ) -> Any:
        if timeout is not None and timeout.total_seconds() <= 0:
            raise exc.internal("Timeout must be positive")

        client = self._require_client()
        return await client.wait_for_task(
            task_uid,
            timeout_in_ms=int(timeout.total_seconds() * 1000) if timeout else None,
        )
