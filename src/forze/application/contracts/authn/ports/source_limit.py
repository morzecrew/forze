"""Port limiting failed credential checks per request source.

A *source* is the client address grouped by prefix: an IPv4 address, or an IPv6 /64, after an
IPv4-mapped address is unmapped. A check runs inside :meth:`SourceLimitPort.attempt`, which
reserves one failure for the source before the check runs and gives it back unless the check
calls :meth:`SourceAttempt.fail`. Because the count rises before the check, no number of
concurrent requests from one source gets more failed checks in a window than the limit allows.
"""

from collections.abc import Awaitable
from contextlib import AbstractAsyncContextManager
from ipaddress import IPv4Address, IPv6Address
from typing import Protocol, runtime_checkable

# ----------------------- #


class SourceAttempt(Protocol):
    """One reserved credential check, handed out by :meth:`SourceLimitPort.attempt`."""

    def fail(self) -> None:
        """Mark this attempt as a failed credential check; its reservation is kept."""
        ...  # pragma: no cover


# ....................... #


@runtime_checkable
class SourceLimitPort(Protocol):
    """Limit on failed credential checks per request source."""

    def attempt(
        self,
        address: IPv4Address | IPv6Address | None,
    ) -> AbstractAsyncContextManager[SourceAttempt]:
        """Reserve one failure for the address's source in the current window, or refuse.

        The reservation is given back when the block exits without :meth:`SourceAttempt.fail`:
        on success, on a refusal, on an error and on cancellation. With no address the attempt
        admits, reserves nothing, and ``fail()`` does nothing.

        :raises CoreException: ``throttled`` (``source_limited``, with ``details["retry_at"]``
            at the window's end) when the source has no failures left this window.
        """
        ...  # pragma: no cover

    def forget(self, address: IPv4Address | IPv6Address) -> Awaitable[None]:
        """Clear the source's current window (an operator unblocking a source)."""
        ...  # pragma: no cover
