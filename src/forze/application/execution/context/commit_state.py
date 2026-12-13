"""Commit-point marker: a root transaction has reached its commit point.

A cross-cutting marker in its own lightweight module (like
:mod:`~forze.application.execution.context.active_operation`) so both the
transaction scope (which sets it) and the invocation boundary (which reads and
clears it) can import it without pulling in each other's heavier dependencies.
"""

from contextvars import ContextVar

import attrs

# ----------------------- #


@attrs.define(slots=True)
class _CommitMark:
    """Mutable commit-reached flag, shared by reference with every task spawned under it."""

    reached: bool = False


# ....................... #

# Module-level (immortal) per-task marker: it must outlive the ``scope`` generator to
# reach the invocation boundary, so it is deliberately not one of the scope's
# reset-in-``finally`` ContextVars. It holds a mutable mark rather than a bool so a
# commit on a task spawned under the boundary (a hedged attempt, a concurrent graph
# step) reaches the boundary too: a spawned task copies the context, hence the mark.
_commit_mark: ContextVar[_CommitMark | None] = ContextVar(
    "tx_root_commit_started",
    default=None,
)
"""Set once a root transaction's body completes and its commit is imminent/in-flight.

A deadline or cancellation surfacing at or after this point means the commit may have
(or has) landed, so the invocation boundary reports a **non-retryable**
``commit_ambiguous`` error instead of a retryable deadline — an at-least-once caller
must not blindly retry into a duplicate. A cancellation the transaction scope no longer
covers stays a cancellation: the top-level boundary records it as ``commit_ambiguous``
(a warning log and a span event) and re-raises. Left set on purpose (a body
failure/cancel before the commit never sets it, so the body stays safely retryable);
the top-level boundary clears it via :func:`reset_commit_started` on entry, and on exit
unless the call was cancelled, so whatever cancelled it can still read it.
"""


# ....................... #


def commit_started() -> bool:
    """Whether a root transaction reached its commit point on this task, or on a task
    spawned since the last :func:`reset_commit_started` here.

    Read by the invocation boundary to tell a deadline that tore a commit (ambiguous
    outcome, non-retryable) from one that fired during the body (safely retryable).
    """

    mark = _commit_mark.get()

    return mark is not None and mark.reached


# ....................... #


def mark_commit_started() -> None:
    """Mark the current root transaction's commit as imminent/in-flight.

    Called by :meth:`~forze.application.execution.context.transaction.TransactionContext.scope`
    once the body completes cleanly, just before the driver commit runs — except for a
    read-only root whose manager answers ``ReadOnlyAware.read_only_enforced()`` for the
    transaction it opened, which cannot commit a write.
    """

    mark = _commit_mark.get()

    if mark is None:
        _commit_mark.set(_CommitMark(reached=True))

    else:
        mark.reached = True


# ....................... #


def reset_commit_started() -> None:
    """Clear the commit-reached flag; called by the top-level invocation boundary.

    Installs a fresh mark instead of clearing the current one in place: the current one
    may belong to an enclosing operation this task was spawned from, whose own reading
    must not be erased, and a task still holding the old one cannot set the new one.
    """

    _commit_mark.set(_CommitMark())
