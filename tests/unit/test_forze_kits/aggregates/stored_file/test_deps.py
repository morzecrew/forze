"""The stored-file deps module names the framework spec its kit catalogues."""

import pytest

from forze.application.contracts.inventory import SpecPlane, SpecSource
from forze.application.execution import DepsRegistry
from forze_kits.aggregates.stored_file import StoredFileDepsModule
from forze_kits.domain.stored_file import StoredFileKitSpec

pytestmark = pytest.mark.unit

# ----------------------- #


def test_framework_specs_matches_the_kit_helper() -> None:
    kit = StoredFileKitSpec(name="files")
    module = StoredFileDepsModule(kit=kit)

    assert module.framework_specs().freeze() == kit.document_contributions().freeze()
    assert [
        (entry.plane, entry.name, entry.source)
        for entry in module.framework_specs().freeze().entries
    ] == [(SpecPlane.DOCUMENT, "files", SpecSource.FRAMEWORK)]


def test_the_frozen_registry_collects_the_module() -> None:
    kit = StoredFileKitSpec(name="files")
    module = StoredFileDepsModule(kit=kit)

    frozen = DepsRegistry.from_modules(module).freeze()

    assert frozen.framework_specs == kit.document_contributions().freeze()
