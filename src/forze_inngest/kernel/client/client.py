from forze_inngest._compat import require_inngest

require_inngest()

# ....................... #

from typing import final

import attrs
import inngest

from forze.application.contracts.transport import DEFAULT_TRANSPORT_GUARD, TransportGuard

from .. import transport
from .._logger import logger
from .config import InngestConfig
from .port import InngestClientPort

# ----------------------- #


@final
@attrs.define(slots=True, kw_only=True)
class InngestClient(InngestClientPort):
    """Thin wrapper around the Inngest Python SDK client."""

    app_id: str
    """Inngest application id."""

    config: InngestConfig = attrs.field(factory=InngestConfig)
    """Optional client configuration."""

    _sdk: inngest.Inngest = attrs.field(
        default=attrs.Factory(
            lambda self: inngest.Inngest(
                app_id=self.app_id,
                is_production=self.config.is_production,
                event_key=(
                    self.config.event_key.get_secret_value()
                    if self.config.event_key is not None
                    else None
                ),
                signing_key=(
                    self.config.signing_key.get_secret_value()
                    if self.config.signing_key is not None
                    else None
                ),
                request_timeout=self.config.request_timeout,
            ),
            takes_self=True,
        ),
        init=False,
        repr=False,
    )

    __judged: bool = attrs.field(default=False, init=False)
    """Whether a guard has judged the client's legs."""
    __guard: TransportGuard = attrs.field(default=DEFAULT_TRANSPORT_GUARD, init=False)
    """The guard holding the client's admitted legs."""

    # ....................... #

    async def initialize(
        self,
        *,
        transport_guard: TransportGuard | None = None,
        transport_target: str = "forze_inngest:InngestClient",
    ) -> None:
        """Admit the legs to the Event API and the REST API. Opens nothing: the SDK sends per
        call.

        Each call judges the legs again, under the guard and target it brings.

        :param transport_guard: The guard the legs are admitted with; ``None`` reports and never
            refuses.
        :param transport_target: The target the legs are judged under.
        :raises CoreException: ``configuration``, code ``core.transport.refused``, when the
            guard refuses a leg.
        """

        guard = transport_guard or DEFAULT_TRANSPORT_GUARD
        previous = self.__guard
        legs = tuple(transport.legs(self._sdk, target=transport_target))

        with previous.changing(guard):
            for leg in legs:
                guard.check(leg)

            if guard is not previous:
                previous.forget(id(self))

            for leg in legs:
                guard.admit(leg, owner=id(self))

        self.__guard = guard

        self.__judged = True

    # ....................... #

    @property
    def native(self) -> inngest.Inngest:
        return self._sdk

    # ....................... #

    async def close(self) -> None:
        """Release client resources.

        No-op: the Inngest SDK holds no persistent connection (events are sent
        over per-call HTTP), matching the previous routed-pool disposal.
        """

        self.__guard.forget(id(self))
        self.__judged = False

    # ....................... #

    async def send(
        self,
        events: inngest.Event | list[inngest.Event],
    ) -> list[str]:
        if not self.__judged:
            # Never initialized: the legs are still judged, under the default guard.
            await self.initialize()

        ids = await self._sdk.send(events)
        logger.debug("Inngest events sent", count=len(ids))
        return ids
