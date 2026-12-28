"""Map Temporal workflow execution descriptions to Forze durable workflow models."""

from datetime import UTC, datetime

from temporalio.client import WorkflowExecutionDescription, WorkflowExecutionStatus

from forze.application.contracts.durable.workflow import (
    DurableWorkflowRunDescription,
    DurableWorkflowRunStatus,
)
from forze.base.exceptions import exc

# ----------------------- #


def _to_utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None

    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)

    return dt


# ....................... #


def status_from_temporal(
    status: WorkflowExecutionStatus | None,
) -> DurableWorkflowRunStatus:
    """Convert Temporal :class:`WorkflowExecutionStatus` to Forze form."""

    if status is None:
        raise exc.internal("Temporal workflow execution has no status")

    statuses = {
        "RUNNING": DurableWorkflowRunStatus.RUNNING,
        "COMPLETED": DurableWorkflowRunStatus.COMPLETED,
        "FAILED": DurableWorkflowRunStatus.FAILED,
        "CANCELED": DurableWorkflowRunStatus.CANCELLED,
        "TERMINATED": DurableWorkflowRunStatus.TERMINATED,
        "CONTINUED_AS_NEW": DurableWorkflowRunStatus.CONTINUED_AS_NEW,
        "TIMED_OUT": DurableWorkflowRunStatus.TIMED_OUT,
        "PAUSED": DurableWorkflowRunStatus.PAUSED,
    }
    return statuses[status.name]


# ....................... #


def description_from_temporal_execution(
    desc: WorkflowExecutionDescription,
) -> DurableWorkflowRunDescription:
    """Convert Temporal :class:`WorkflowExecutionDescription` to Forze form."""

    return DurableWorkflowRunDescription(
        workflow_id=desc.id,
        run_id=desc.run_id,
        workflow_name=desc.workflow_type,
        status=status_from_temporal(desc.status),
        started_at=_to_utc(desc.start_time),
        closed_at=_to_utc(desc.close_time),
        failure_message=None,
        failure_type=None,
    )
