"""Deps module naming the realtime offline collections' framework specs for startup validation."""

from typing import final

import attrs

from forze.application.contracts.deps import Deps, DepsModule
from forze.application.contracts.inventory import SpecRegistry

from .inventory import realtime_document_contributions
from .mailbox import CursorDocumentSpec, MailboxDocumentSpec

# ----------------------- #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class RealtimeDocumentsDepsModule(DepsModule):
    """Name the realtime mailbox and cursor collections this deployment wires for startup
    validation.

    Registers no port; it exists so the deps registry collects the framework specs the
    offline collections resolve (RFC 0117 row 10). Pass only the collections the deployment
    binds.
    """

    mailbox: MailboxDocumentSpec | None = None
    """The mailbox collection, when this deployment binds it."""

    cursor: CursorDocumentSpec | None = None
    """The cursor collection, when this deployment binds it."""

    # ....................... #

    def __call__(self) -> Deps:
        return Deps()

    def framework_specs(self) -> SpecRegistry:
        """The mailbox and cursor specs, catalogued as
        :func:`~.inventory.realtime_document_contributions` catalogues them."""

        return realtime_document_contributions(mailbox=self.mailbox, cursor=self.cursor)
