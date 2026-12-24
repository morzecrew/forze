"""Deps module naming the progress plane's framework document specs for startup validation."""

from typing import final

import attrs

from forze.application.contracts.deps import Deps, DepsModule
from forze.application.contracts.inventory import SpecRegistry
from forze.application.contracts.outbox import OutboxSpec
from forze.application.contracts.realtime import RealtimeSignal

from .inventory import progress_spec_contributions
from .record import JobDocumentSpec

# ----------------------- #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class ProgressDepsModule(DepsModule):
    """Name the progress specs this deployment wires for startup validation.

    Registers no port; it exists so the deps registry collects the framework specs the
    progress plane resolves (RFC 0117 row 10). Pass only the halves the deployment binds.
    """

    spec: JobDocumentSpec | None = None
    """The job collection, when this deployment binds it."""

    outbox_spec: OutboxSpec[RealtimeSignal] | None = None
    """The transitions route, when this deployment binds it."""

    # ....................... #

    def __call__(self) -> Deps:
        return Deps()

    def framework_specs(self) -> SpecRegistry:
        """The progress specs, catalogued as
        :func:`~.inventory.progress_spec_contributions` catalogues them."""

        return progress_spec_contributions(spec=self.spec, outbox_spec=self.outbox_spec)
