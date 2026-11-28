"""Telling a recovery loop that a run is waiting, and when the next one comes due.

The recovery loop claims due runs by sweeping the store on an interval. Two optional
contracts let it start a run without waiting out that interval:

- a :class:`DurableRunWakeSource` calls it back when a run is recorded, so it sweeps at once;
- a store that is :class:`DurableRunDueAware` says how long until its earliest delayed run
  is due, so the loop sleeps until then rather than a whole interval.

Neither claims anything. The sweep stays the only path to a claim, and the claim stays the
store's atomic statement, so a wake that arrives twice, late, or for a run another worker
took costs one empty sweep and never a second execution.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import timedelta
from typing import Protocol, runtime_checkable

# ----------------------- #

DurableRunWake = Callable[[str | None], None]
"""Called with the function name of a run that may now be claimable, or ``None`` when any
run may be: a source that has just started listening says so, since it heard nothing that
was recorded before."""


@runtime_checkable
class DurableRunWakeSource(Protocol):
    """Hears that runs were recorded, from every process writing to the store."""

    def listen(self, wake: DurableRunWake) -> Awaitable[None]:
        """Call *wake* for each run recorded, until cancelled.

        Call ``wake(None)`` once listening has begun, so the loop sweeps whatever was
        recorded before. Raise, or return, when the source fails: the loop keeps sweeping
        on its interval meanwhile and listens again after a backoff.
        """
        ...  # pragma: no cover


# ....................... #


@runtime_checkable
class DurableRunDueAware(Protocol):
    """A run store that reports when its earliest delayed run comes due."""

    def next_due_in(
        self,
        *,
        functions: frozenset[str] | None = None,
    ) -> Awaitable[timedelta | None]:
        """How long until the earliest ``PENDING`` run that is not due yet becomes due.

        Measured on the store's clock, the one the recovery scan compares due times against,
        so a caller can sleep for it whatever its own clock says. Only runs the scan would
        claim count: a bound tenant scopes it as ``claim_abandoned`` is scoped, and
        *functions* restricts it to those names. ``None`` when no run is delayed. A run
        already due is not counted, so a due run some other worker holds back never makes
        the caller spin.
        """
        ...  # pragma: no cover
