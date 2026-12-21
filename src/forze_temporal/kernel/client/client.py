from forze_temporal._compat import require_temporal

require_temporal()

# ....................... #

import base64
from typing import Any, final

import attrs
from pydantic import BaseModel
from temporalio.client import (
    Client,
    ScheduleActionStartWorkflow,
    ScheduleUpdate,
    ScheduleUpdateInput,
    WorkflowHandle,
)
from temporalio.contrib.pydantic import pydantic_data_converter
from temporalio.exceptions import WorkflowAlreadyStartedError

from forze.application.contracts.durable.workflow import (
    SCHEDULE_NOT_FOUND_CODE,
    DurableWorkflowRunDescription,
    DurableWorkflowScheduleDescription,
    DurableWorkflowScheduleTiming,
)
from forze.application.contracts.transport import (
    DEFAULT_TRANSPORT_GUARD,
    TransportGuard,
    TransportLeg,
)
from forze.base.exceptions import exc
from forze.base.primitives import GuardedLifecycle

from .. import transport
from .._logger import logger
from .errors import map_id_errors
from .port import TemporalClientPort
from .schedule_mapping import (
    build_schedule,
    description_from_list_entry,
    description_from_temporal,
    timing_to_schedule_spec,
)
from .schedule_types import TemporalScheduleListPage
from .value_objects import TemporalConfig, TemporalStartOptions
from .workflow_mapping import description_from_temporal_execution

# ----------------------- #

_DEFAULT_SCHEDULE_PAGE_SIZE = 100
"""Server page size used when the caller asks for an unbounded listing."""

_SCHEDULE_CURSOR_SEPARATOR = "."
"""Splits a schedule cursor into page token and intra-page offset.

Outside the urlsafe base64 alphabet, so a separator-free cursor is unambiguously a
bare page token — the shape earlier versions emitted.
"""


def _encode_schedule_cursor(page_token: bytes | None, offset: int) -> str | None:
    """Encode a resume position: a server page token plus an offset inside that page.

    A page token alone cannot express where to resume, because the client-side filters
    can exhaust ``limit`` in the *middle* of a page: the next page's token would skip
    the entries of the current page that were fetched but never yielded. ``offset``
    counts entries of the page that ``page_token`` fetches, so that tail is handed back
    on the following call. Offset zero encodes to the bare token.
    """

    encoded = base64.urlsafe_b64encode(page_token).decode() if page_token else ""

    if offset == 0:
        return encoded or None

    return f"{encoded}{_SCHEDULE_CURSOR_SEPARATOR}{offset}"


def _decode_schedule_cursor(cursor: str | None) -> tuple[bytes | None, int]:
    """Inverse of :func:`_encode_schedule_cursor`; a malformed cursor is caller-caused."""

    if not cursor:
        return None, 0

    encoded, _, raw_offset = cursor.partition(_SCHEDULE_CURSOR_SEPARATOR)

    try:
        # ``binascii.Error`` (bad padding) subclasses ValueError, as does a
        # non-numeric offset.
        offset = int(raw_offset) if raw_offset else 0
        # validate=True, because the permissive default *discards* non-alphabet
        # characters instead of rejecting them: a cursor of pure garbage decoded to b""
        # and was sent on as "start from the beginning", silently restarting the walk
        # rather than raising the documented refusal.
        token = (
            base64.b64decode(encoded.encode(), altchars=b"-_", validate=True) if encoded else None
        )

    except ValueError as error:
        raise exc.validation(
            "Malformed schedule page token",
            code="schedule.page_token_invalid",
        ) from error

    if offset < 0:
        raise exc.validation(
            "Malformed schedule page token",
            code="schedule.page_token_invalid",
        )

    return token, offset


def _listed_workflow(entry: object) -> str | None:
    """The workflow a listed schedule starts, or ``None`` when the entry does not say."""

    action = getattr(getattr(entry, "schedule", None), "action", None)
    workflow = getattr(action, "workflow", None)

    return workflow if isinstance(workflow, str) else None


# ....................... #


def _accepts_schedule(
    description: DurableWorkflowScheduleDescription,
    *,
    schedule_id_prefix: str | None,
    workflow_name: str | None,
) -> bool:
    """Whether a listed schedule passes the caller's filters.

    Prefix filtering is applied client-side: visibility-query support for
    ``ScheduleId STARTS_WITH`` varies by server version and visibility store, so
    relying on it could silently return unfiltered pages. Filtering here (like
    ``workflow_name``) keeps the guarantee independent of the backing server, and
    skipped entries do not consume the requested ``limit``.
    """

    if schedule_id_prefix is not None and not description.schedule_id.startswith(
        schedule_id_prefix
    ):
        return False

    return workflow_name is None or description.workflow_name == workflow_name


@final
@attrs.define(slots=True)
class TemporalClient(TemporalClientPort):
    """Low level client for temporal.io."""

    __client: Client | None = attrs.field(default=None, init=False)
    __lifecycle: GuardedLifecycle = attrs.field(factory=GuardedLifecycle, init=False)
    __leg: TransportLeg | None = attrs.field(default=None, init=False)
    """The leg admitted when the client opened; a guard a later call brings judges it again."""
    __guard: TransportGuard = attrs.field(default=DEFAULT_TRANSPORT_GUARD, init=False)
    """The guard holding the open client's admitted leg."""

    # ....................... #
    # Lifecycle

    async def initialize(
        self,
        host: str,
        *,
        config: TemporalConfig = TemporalConfig(),
        transport_guard: TransportGuard | None = None,
        transport_target: str = "forze_temporal:TemporalClient",
    ) -> None:
        """Connect to the server, once; later calls connect nothing.

        The leg is admitted before anything connects.

        :param host: The server address, ``host:port``.
        :param config: Client configuration.
        :param transport_guard: The guard the leg is admitted with; ``None`` reports and never
            refuses. On an open client it judges the leg the client opened, and the call raises
            where it refuses that leg.
        :param transport_target: The target the leg is judged under.
        :raises CoreException: ``configuration``, code ``core.transport.refused``, when the
            guard refuses the leg.
        """

        opened = False

        async def setup() -> None:
            nonlocal opened
            guard = transport_guard or DEFAULT_TRANSPORT_GUARD
            leg = transport.leg(host, config.tls, target=transport_target)

            try:
                guard.admit(leg, owner=id(self))
                self.__leg, self.__guard = leg, guard
                opened = True
                # Only forward optional security kwargs when set so the default
                # connect call stays byte-identical to previous releases.
                connect_kwargs: dict[str, Any] = {}

                if config.tls:
                    connect_kwargs["tls"] = config.tls

                if config.api_key is not None:
                    connect_kwargs["api_key"] = config.api_key.get_secret_value()

                if config.rpc_metadata:
                    connect_kwargs["rpc_metadata"] = dict(config.rpc_metadata)

                self.__client = await Client.connect(
                    host,
                    namespace=config.namespace,
                    lazy=config.lazy,
                    data_converter=config.data_converter or pydantic_data_converter,
                    interceptors=config.interceptors or [],
                    **connect_kwargs,
                )

            except BaseException:
                guard.forget(id(self))
                raise

            logger.trace("Temporal client connected", host=host, namespace=config.namespace)

        await self.__lifecycle.initialize(
            setup,
            ready=lambda: self.__client is not None,
        )

        # Opened by an earlier call: a guard this one brings judges the open leg too.
        if not opened and transport_guard is not None and self.__leg is not None:
            leg = attrs.evolve(self.__leg, target=transport_target)
            previous = self.__guard

            with previous.changing(transport_guard):
                transport_guard.check(leg)

                if transport_guard is not previous:
                    previous.forget(id(self))

                transport_guard.admit(leg, owner=id(self))
            self.__guard = transport_guard

    # ....................... #

    async def close(self) -> None:
        async def teardown() -> None:
            self.__client = None
            self.__guard.forget(id(self))
            logger.trace("Temporal client closed")

        await self.__lifecycle.close(teardown)

    # ....................... #

    def __require_client(self) -> Client:
        if self.__client is None:
            raise exc.internal("Temporal client is not initialized")

        return self.__client

    # ....................... #

    @property
    def native(self) -> Client:
        """The configured :class:`temporalio.client.Client` this port drives.

        The escape hatch, for SDK surface the port deliberately omits — child workflows,
        continue-as-new, workflow-update polling, exotic start options. It is the *same*
        connection every port method uses, so it carries the configured data converter
        (payload encryption included), the interceptor stack, and the config's rpc
        metadata. That is the whole point: a second hand-built ``Client.connect`` carries
        none of them, and writes plaintext into a deployment that believes its payloads
        are sealed.

        Named ``native``, not ``raw``: nothing about this client is raw.

        Anything reachable *through* the port goes through the port — the port is what
        the mock, the DST oracle, tenancy and error mapping can see.
        """

        return self.__require_client()

    # ....................... #

    async def health(self) -> tuple[str, bool]:
        try:
            await self.__require_client().count_workflows()
            return "ok", True

        except Exception as e:
            logger.debug("Temporal health check failed", exc_info=True)
            return str(e), False

    # ....................... #
    # Main API

    async def describe_workflow(
        self,
        workflow_id: str,
        *,
        run_id: str | None = None,
    ) -> DurableWorkflowRunDescription:
        h = self.get_workflow_handle(workflow_id, run_id=run_id)

        with map_id_errors("workflow", workflow_id):
            desc = await h.describe()

        return description_from_temporal_execution(desc)

    # ....................... #

    async def start_workflow(
        self,
        queue: str,
        name: str,
        arg: BaseModel,
        *,
        workflow_id: str,
        raise_on_already_started: bool = True,
        options: TemporalStartOptions | None = None,
    ) -> WorkflowHandle[Any, Any]:
        c = self.__require_client()

        with map_id_errors("workflow", workflow_id):
            try:
                handle = await c.start_workflow(
                    workflow=name,
                    id=workflow_id,
                    task_queue=queue,
                    arg=arg,
                    **(options.as_start_kwargs() if options is not None else {}),
                )

            except WorkflowAlreadyStartedError:
                if raise_on_already_started:
                    raise

                handle = c.get_workflow_handle(workflow_id)

        return handle

    # ....................... #

    def get_workflow_handle(
        self,
        workflow_id: str,
        *,
        run_id: str | None = None,
        result_type: type | None = None,
    ) -> WorkflowHandle[Any, Any]:
        c = self.__require_client()

        return c.get_workflow_handle(
            workflow_id,
            run_id=run_id,
            result_type=result_type,
        )

    # ....................... #

    async def signal_workflow(
        self,
        workflow_id: str,
        *,
        signal: str,
        arg: BaseModel,
        run_id: str | None = None,
    ) -> None:
        h = self.get_workflow_handle(workflow_id, run_id=run_id)

        with map_id_errors("workflow", workflow_id):
            await h.signal(signal=signal, arg=arg)

    # ....................... #

    async def query_workflow(
        self,
        workflow_id: str,
        *,
        query: str,
        arg: BaseModel,
        run_id: str | None = None,
        result_type: type | None = None,
    ) -> Any:
        h = self.get_workflow_handle(workflow_id, run_id=run_id)

        with map_id_errors("workflow", workflow_id):
            return await h.query(query=query, arg=arg, result_type=result_type)

    # ....................... #

    async def update_workflow(
        self,
        workflow_id: str,
        *,
        update: str,
        arg: BaseModel,
        run_id: str | None = None,
        result_type: type | None = None,
    ) -> Any:
        h = self.get_workflow_handle(workflow_id, run_id=run_id)

        with map_id_errors("workflow", workflow_id):
            return await h.execute_update(  # type: ignore[misc]
                update=update,
                arg=arg,
                result_type=result_type,
            )

    # ....................... #

    async def get_workflow_result(
        self,
        workflow_id: str,
        *,
        run_id: str | None = None,
        result_type: type | None = None,
    ) -> Any:
        h = self.get_workflow_handle(
            workflow_id,
            run_id=run_id,
            result_type=result_type,
        )

        with map_id_errors("workflow", workflow_id):
            return await h.result()

    # ....................... #

    async def cancel_workflow(
        self,
        workflow_id: str,
        *,
        run_id: str | None = None,
    ) -> None:
        h = self.get_workflow_handle(workflow_id, run_id=run_id)

        with map_id_errors("workflow", workflow_id):
            await h.cancel()

    # ....................... #

    async def terminate_workflow(
        self,
        workflow_id: str,
        *,
        reason: str | None = None,
        run_id: str | None = None,
    ) -> None:
        h = self.get_workflow_handle(workflow_id, run_id=run_id)

        with map_id_errors("workflow", workflow_id):
            await h.terminate(reason=reason)

    # ....................... #
    # Schedules

    async def create_schedule(
        self,
        schedule_id: str,
        *,
        workflow_name: str,
        queue: str,
        arg: BaseModel,
        timing: DurableWorkflowScheduleTiming,
        workflow_id: str,
        trigger_immediately: bool = False,
        note: str | None = None,
    ) -> None:
        c = self.__require_client()
        schedule = build_schedule(
            workflow_name=workflow_name,
            queue=queue,
            arg=arg,
            workflow_id=workflow_id,
            timing=timing,
            note=note,
        )

        with map_id_errors("schedule", schedule_id):
            await c.create_schedule(
                schedule_id,
                schedule,
                trigger_immediately=trigger_immediately,
            )

    # ....................... #

    async def update_schedule(
        self,
        schedule_id: str,
        *,
        workflow_name: str,
        queue: str,
        arg: BaseModel | None,
        timing: DurableWorkflowScheduleTiming | None,
        workflow_id: str | None,
        note: str | None,
    ) -> None:
        c = self.__require_client()
        handle = c.get_schedule_handle(schedule_id)

        def updater(input: ScheduleUpdateInput) -> ScheduleUpdate:
            sched = input.description.schedule
            action = sched.action

            if not isinstance(action, ScheduleActionStartWorkflow):
                raise exc.internal("Schedule action is not a start-workflow action")

            if arg is not None:
                action.args = [arg]

            if workflow_id is not None:
                action.id = workflow_id

            action.workflow = workflow_name
            action.task_queue = queue

            if timing is not None:
                sched.spec = timing_to_schedule_spec(timing)

            if note is not None:
                sched.state.note = note

            return ScheduleUpdate(schedule=sched)

        with map_id_errors("schedule", schedule_id):
            await handle.update(updater)

    # ....................... #

    async def delete_schedule(self, schedule_id: str) -> None:
        c = self.__require_client()
        handle = c.get_schedule_handle(schedule_id)

        with map_id_errors("schedule", schedule_id):
            await handle.delete()

    # ....................... #

    async def pause_schedule(
        self,
        schedule_id: str,
        *,
        note: str | None = None,
    ) -> None:
        c = self.__require_client()
        handle = c.get_schedule_handle(schedule_id)

        with map_id_errors("schedule", schedule_id):
            await handle.pause(note=note or "")

    # ....................... #

    async def unpause_schedule(
        self,
        schedule_id: str,
        *,
        note: str | None = None,
    ) -> None:
        c = self.__require_client()
        handle = c.get_schedule_handle(schedule_id)

        with map_id_errors("schedule", schedule_id):
            await handle.unpause(note=note or "")

    # ....................... #

    async def trigger_schedule(self, schedule_id: str) -> None:
        c = self.__require_client()
        handle = c.get_schedule_handle(schedule_id)

        with map_id_errors("schedule", schedule_id):
            await handle.trigger()

    # ....................... #

    async def describe_schedule(
        self,
        schedule_id: str,
        *,
        workflow_name: str | None = None,
    ) -> DurableWorkflowScheduleDescription:
        c = self.__require_client()

        handle = c.get_schedule_handle(schedule_id)

        with map_id_errors("schedule", schedule_id):
            desc = await handle.describe()

        action = desc.schedule.action
        action_workflow = action.workflow if isinstance(action, ScheduleActionStartWorkflow) else ""

        # Checked before the timing is mapped: another workflow's schedule is not found, even
        # one whose timing forze cannot express.
        if workflow_name is not None and action_workflow != workflow_name:
            raise exc.not_found(
                f"Schedule {schedule_id!r} is not for workflow {workflow_name!r}",
                code=SCHEDULE_NOT_FOUND_CODE,
            )

        return description_from_temporal(desc, workflow_name=action_workflow)

    # ....................... #

    async def list_schedules(
        self,
        *,
        workflow_name: str | None = None,
        limit: int | None = None,
        next_page_token: str | None = None,
        schedule_id_prefix: str | None = None,
    ) -> TemporalScheduleListPage:
        c = self.__require_client()
        page_size = limit if limit is not None else _DEFAULT_SCHEDULE_PAGE_SIZE

        page_token, offset = _decode_schedule_cursor(next_page_token)

        descriptions: list[DurableWorkflowScheduleDescription] = []

        iterator = await c.list_schedules(
            page_size=page_size,
            next_page_token=page_token,
        )

        # Pages are walked explicitly instead of with ``async for`` so that the token
        # of the page being read stays in hand: filtering can stop the scan mid-page,
        # and only ``(this page's token, position in it)`` resumes without dropping the
        # entries that were fetched but never yielded.
        while True:
            await iterator.fetch_next_page()
            page = iterator.current_page or ()

            if offset > len(page):
                # No cursor this method mints can point past its own page, so this is a
                # tampered or stale one. Skipping ahead would silently drop every entry
                # the page holds and report the remainder as the whole answer — the same
                # duplicate-or-lose failure the strict base64 decode refuses up front.
                raise exc.validation(
                    "Malformed schedule page token",
                    code="schedule.page_token_invalid",
                )

            index = offset
            offset = 0  # only the page this call resumes into starts mid-way

            while index < len(page):
                entry = page[index]
                index += 1

                # Filtered before mapping: an entry the caller did not ask for is never mapped,
                # so it can neither fail the listing nor log about a timing it cannot express.
                if schedule_id_prefix is not None and not entry.id.startswith(schedule_id_prefix):
                    continue

                if workflow_name is not None and _listed_workflow(entry) not in (
                    None,
                    workflow_name,
                ):
                    continue

                mapped = description_from_list_entry(entry)

                if mapped is None or not _accepts_schedule(
                    mapped,
                    schedule_id_prefix=schedule_id_prefix,
                    workflow_name=workflow_name,
                ):
                    continue

                descriptions.append(mapped)

                if limit is None or len(descriptions) < limit:
                    continue

                return TemporalScheduleListPage(
                    descriptions=tuple(descriptions),
                    next_page_token=(
                        _encode_schedule_cursor(page_token, index)
                        if index < len(page)
                        else _encode_schedule_cursor(iterator.next_page_token, 0)
                    ),
                )

            if iterator.next_page_token is None:
                return TemporalScheduleListPage(
                    descriptions=tuple(descriptions),
                    next_page_token=None,
                )

            page_token = iterator.next_page_token
