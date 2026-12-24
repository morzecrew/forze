"""Deps module naming the stored-file collection's framework spec for startup validation."""

from typing import final

import attrs

from forze.application.contracts.deps import Deps, DepsModule
from forze.application.contracts.inventory import SpecRegistry
from forze_kits.domain.stored_file import StoredFileKitSpec

# ----------------------- #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class StoredFileDepsModule(DepsModule):
    """Name the stored-file collection this deployment wires for startup validation.

    Registers no port; it exists so the deps registry collects the framework spec the
    stored-file kit resolves (RFC 0117 row 10).
    """

    kit: StoredFileKitSpec
    """The stored-file kit whose document collection this deployment binds."""

    # ....................... #

    def __call__(self) -> Deps:
        return Deps()

    def framework_specs(self) -> SpecRegistry:
        """The stored-file collection, catalogued as
        :meth:`~forze_kits.domain.stored_file.StoredFileKitSpec.document_contributions`
        catalogues it."""

        return self.kit.document_contributions()
