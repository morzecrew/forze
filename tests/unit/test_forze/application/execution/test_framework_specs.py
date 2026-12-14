"""The framework specs deps modules and registered providers may resolve, collected into one
catalogue when the deps registry freezes, and never reconciled."""

from __future__ import annotations

import attrs
import pytest
from pydantic import BaseModel

from forze.application.contracts.deps import DepKey
from forze.application.contracts.document import DocumentSpec
from forze.application.contracts.inventory import SpecRegistry, SpecSource
from forze.application.execution import Deps, DepsRegistry, FrameworkSpecSource, build_runtime
from forze.base.exceptions import CoreException, ExceptionKind

# ----------------------- #


class _Read(BaseModel):
    id: str


class _Other(BaseModel):
    id: str
    name: str


_TRAIL = DocumentSpec(name="trail", read=_Read)

_SOURCE = DepKey[object]("test.framework_specs")


@attrs.define(slots=True, frozen=True)
class _Source:
    """A deps module naming *specs* as forze's, registering nothing unless told to."""

    specs: tuple[DocumentSpec, ...] = (_TRAIL,)  # type: ignore[type-arg]
    source: SpecSource = SpecSource.FRAMEWORK
    registers_itself: bool = False

    def __call__(self) -> Deps:
        return Deps.plain({_SOURCE: self}) if self.registers_itself else Deps()

    def framework_specs(self) -> SpecRegistry:
        return SpecRegistry().register(*self.specs, source=self.source)


def _names(registry: DepsRegistry) -> list[str]:
    return [entry.name for entry in registry.freeze().framework_specs.entries]


# ....................... #


class TestCollectedAtFreeze:
    def test_empty_when_nothing_contributes(self) -> None:
        assert DepsRegistry().freeze().framework_specs.entries == ()

    def test_a_module_contributes(self) -> None:
        assert isinstance(_Source(), FrameworkSpecSource)
        assert _names(DepsRegistry.from_modules(_Source())) == ["trail"]

    def test_a_provider_in_built_deps_contributes(self) -> None:
        assert _names(DepsRegistry().with_deps(Deps.plain({_SOURCE: _Source()}))) == ["trail"]

    def test_a_class_registered_as_a_factory_contributes_nothing(self) -> None:
        assert _names(DepsRegistry().with_deps(Deps.plain({_SOURCE: _Source}))) == []

    def test_a_module_that_registers_itself_contributes_once(self) -> None:
        assert _names(DepsRegistry.from_modules(_Source(registers_itself=True))) == ["trail"]

    def test_equal_specs_from_two_sources_fold(self) -> None:
        other = DocumentSpec(name="other", read=_Read)

        names = _names(DepsRegistry.from_modules(_Source(), _Source(specs=(_TRAIL, other))))

        assert names == ["other", "trail"]

    def test_different_specs_under_one_name_refuse_the_freeze(self) -> None:
        clash = DocumentSpec(name="trail", read=_Other)

        with pytest.raises(CoreException) as caught:
            DepsRegistry.from_modules(_Source(), _Source(specs=(clash,))).freeze()

        assert caught.value.kind is ExceptionKind.CONFIGURATION
        assert "Two different specs are registered as" in caught.value.summary

    def test_an_entry_not_catalogued_as_the_frameworks_refuses_the_freeze(self) -> None:
        with pytest.raises(CoreException) as caught:
            DepsRegistry.from_modules(_Source(source=SpecSource.AUTHOR)).freeze()

        assert caught.value.code == "framework_spec_not_framework"
        assert "document:trail" in caught.value.summary


class TestNeverReconciled:
    @pytest.mark.parametrize("with_registry", [False, True], ids=["no-registry", "registry"])
    def test_a_catalogued_spec_nothing_binds_is_not_refused(self, with_registry: bool) -> None:
        runtime = build_runtime(_Source(), specs=SpecRegistry().freeze() if with_registry else None)

        assert [entry.name for entry in runtime.deps.framework_specs.entries] == ["trail"]

        if with_registry:
            # The resolve-time guard reads the application's inventory alone.
            assert runtime.scope_deps.inventory_guard is not None
            assert runtime.scope_deps.inventory_guard.catalogued == frozenset()

        else:
            assert runtime.scope_deps.inventory_guard is None
