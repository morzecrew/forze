"""The audit port."""

from collections.abc import Awaitable
from typing import Protocol, runtime_checkable

from forze.base.primitives import StrKey

from .value_objects import AuditEntry

# ----------------------- #


@runtime_checkable
class AuditPort(Protocol):  # pragma: no cover
    """Writes audit rows.

    A write **joins the transaction that is open** when it is made, so a row recorded inside
    an operation's transaction commits or rolls back with the operation's own write; outside
    one it commits on its own. The audit hooks rely on both halves: an admitted operation's
    row is written inside its transaction, a failed or denied one's after it has closed.
    """

    def record(self, entry: AuditEntry) -> Awaitable[None]:
        """Write *entry*."""
        ...


# ....................... #


@runtime_checkable
class TxScopedAuditPort(AuditPort, Protocol):  # pragma: no cover
    """An :class:`AuditPort` whose rows can join a named transaction route.

    A port that writes through a document store knows the route its rows commit in; a caller
    that must make its own write atomic with the audit row opens that route's scope around
    both, so the two commit or roll back together.
    """

    tx_route: StrKey
    """The transaction route whose open scope the port's writes join."""
