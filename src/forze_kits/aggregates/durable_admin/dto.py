"""Request/response DTOs for the durable run admin operations."""

from datetime import datetime
from typing import Self

from pydantic import Field, model_validator

from forze.application.contracts.durable.function import DurableRunStatus
from forze.base.primitives import JsonDict
from forze.domain.models import BaseDTO

# ----------------------- #

MAX_RUN_PAGE: int = 200
"""The most runs one listing returns."""

# ....................... #


class DurableRunListRequestDTO(BaseDTO):
    """A page of the bound tenant's runs, newest first."""

    status: DurableRunStatus | None = None
    """Only runs in this status."""

    name: str | None = None
    """Only runs of this durable function."""

    limit: int = Field(default=50, ge=1, le=MAX_RUN_PAGE)
    """The most runs on the page."""

    cursor: str | None = None
    """The previous page's ``next_cursor``, for the next, older page."""


# ....................... #


class DurableRunRefDTO(BaseDTO):
    """One run, named by its id (the route's ``{id}``)."""

    id: str
    """The run id."""


# ....................... #


class DurableRunDTO(BaseDTO):
    """A run as an operator sees it. Its input and output appear only when the registry is built
    with ``payloads="included"``; its idempotency key and tenant never do."""

    run_id: str
    name: str
    status: DurableRunStatus
    attempts: int
    error: str | None = None
    created_at: datetime | None = None
    available_at: datetime | None = None
    cancel_requested_at: datetime | None = None
    cancel_refused_at: datetime | None = None
    payloads_unreadable: bool = False
    """The run's payloads could not be decrypted, so it is listed without them."""

    input: JsonDict | None = None
    output: JsonDict | None = None


# ....................... #


class DurableRunPageDTO(BaseDTO):
    """One page of runs."""

    runs: list[DurableRunDTO]
    next_cursor: str | None = None
    """Pass back as ``cursor`` for the next, older page; ``None`` on the last."""


# ....................... #


class DurableRequeueFailedRequestDTO(BaseDTO):
    """Requeue failed runs: these ids, or every failed run of one function."""

    run_ids: list[str] | None = None
    name: str | None = None

    @model_validator(mode="after")
    def _scoped(self) -> Self:
        # Requeueing every failed run of every function is never what a console means.
        if not self.run_ids and self.name is None:
            raise ValueError("Name the failed runs to requeue: run_ids, or a function name")

        return self


# ....................... #


class DurableRequeueQuarantinedRequestDTO(BaseDTO):
    """Requeue quarantined runs: these ids or, when omitted, every quarantined run in scope.

    In scope means the bound tenant's runs. With ``tenant_required=False`` and no tenant bound,
    omitting the ids requeues every quarantined run only while none of them belongs to a
    tenant; otherwise it is refused (``durable.requeue_unscoped``): bind the tenant or name the
    runs.
    """

    run_ids: list[str] | None = None


# ....................... #


class DurableRequeueResultDTO(BaseDTO):
    """How many runs went back to the queue."""

    requeued: int


# ....................... #


class DurableCancelResultDTO(BaseDTO):
    """Whether the cancel was recorded; ``False`` for a run already finished or not visible."""

    requested: bool
