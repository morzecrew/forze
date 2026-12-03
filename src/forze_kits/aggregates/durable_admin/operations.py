"""Durable run admin operation kernel suffixes (list, inspect, cancel and requeue runs).

They change runs, so the registry refuses to build without a guard that decides authorization.
"""

from enum import StrEnum
from typing import final

# ----------------------- #


@final
class DurableAdminKernelOp(StrEnum):
    """Kernel segments (suffix only) for durable run admin usecase keys."""

    LIST_RUNS = "list_runs"
    """List the bound tenant's runs, newest first."""

    GET_RUN = "get_run"
    """Inspect one run."""

    CANCEL_RUN = "cancel_run"
    """Ask a run to stop."""

    REQUEUE_FAILED = "requeue_failed"
    """Requeue failed runs, by id or by function name."""

    REQUEUE_QUARANTINED = "requeue_quarantined"
    """Requeue runs recovery gave up on."""
