"""A deps module adds startup steps of its own, and names the checks it expects some step to make.

The runtime adds the steps to its plan and reports each expected check no step covers on the
production posture's channel: refused in production unless exempted, a warning anywhere else.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any
from unittest.mock import MagicMock

import attrs
import pytest
from pydantic import BaseModel

from forze.application.contracts.deps import DepKey
from forze.application.contracts.execution import LifecycleStep
from forze.application.contracts.inventory import FrozenSpecRegistry, SpecRegistry, SpecSource
from forze.application.contracts.storage import StorageSpec
from forze.application.execution import (
    POSTURE_REFUSED,
    Deps,
    DepsRegistry,
    ExecutionContext,
    Exempt,
    ProductionPosture,
    WiringFinding,
    build_runtime,
    check_wiring,
)
from forze.application.execution import runtime as runtime_module
from forze.application.execution.lifecycle import FrozenLifecyclePlan
from forze.application.execution.operations.registry import OperationRegistry
from forze.base.exceptions import CoreException

# ----------------------- #


class _Settings(BaseModel):
    env: str | None = None


def _posture(env: str = "prod", **kwargs: Any) -> ProductionPosture:
    return ProductionPosture(
        settings=_Settings(env=env), environment="env", non_production={"dev"}, **kwargs
    )


@attrs.define(slots=True, frozen=True, kw_only=True)
class _Contributor:
    """A deps module expecting ``check:a`` and ``check:b`` unless a step covers them,
    contributing whatever it is given."""

    steps: tuple[LifecycleStep, ...] = ()
    seen: list[FrozenSpecRegistry | None] = attrs.field(factory=list, eq=False)
    plans: list[FrozenLifecyclePlan] = attrs.field(factory=list, eq=False)
    catalogues: list[FrozenSpecRegistry] = attrs.field(factory=list, eq=False)

    def __call__(self) -> Deps:
        return Deps()

    def lifecycle_steps(
        self,
        specs: FrozenSpecRegistry | None,
        plan: FrozenLifecyclePlan,
        framework: FrozenSpecRegistry,
    ) -> Iterable[LifecycleStep]:
        self.seen.append(specs)
        self.plans.append(plan)
        self.catalogues.append(framework)
        return self.steps

    def startup_expectations(
        self,
        specs: FrozenSpecRegistry | None,
        plan: FrozenLifecyclePlan,
        framework: FrozenSpecRegistry,
    ) -> Iterable[WiringFinding]:
        self.catalogues.append(framework)
        covered = {target for step in plan.graph.steps.values() for target in step.covers}

        return tuple(
            WiringFinding(source="test", target=f"check:{name}", rule="not checked")
            for name in ("a", "b")
            if f"check:{name}" not in covered
        )


@attrs.define(slots=True, frozen=True, kw_only=True)
class _RegistersItself(_Contributor):
    """A deps module that registers itself as a provider too."""

    def __call__(self) -> Deps:
        return Deps.plain({_CHECKS: self})


_CHECKS = DepKey[object]("test.checks")


class _NamesForzeSpecs:
    """A deps module naming one framework spec, registering nothing."""

    def __call__(self) -> Deps:
        return Deps()

    def framework_specs(self) -> SpecRegistry:
        return SpecRegistry().register(StorageSpec(name="trail"), source=SpecSource.FRAMEWORK)


def _step(step_id: str, **kwargs: Any) -> LifecycleStep:
    return LifecycleStep(id=step_id, **kwargs)


# ....................... #


class TestContributedSteps:
    def test_the_frozen_registry_carries_its_contributing_modules(self) -> None:
        contributor = _Contributor()

        frozen = DepsRegistry.from_modules(contributor).freeze()

        assert frozen.lifecycle_contributors == (contributor,)

    def test_built_deps_carry_the_providers_that_contribute(self) -> None:
        provider = _Contributor()

        frozen = DepsRegistry().with_deps(Deps.plain({_CHECKS: provider})).freeze()

        assert frozen.lifecycle_contributors == (provider,)

    def test_a_module_that_registers_itself_contributes_once(self) -> None:
        module = _RegistersItself()

        frozen = DepsRegistry.from_modules(module).freeze()

        assert frozen.lifecycle_contributors == (module,)

    def test_a_module_passed_twice_contributes_once(self) -> None:
        module = _Contributor()

        frozen = DepsRegistry.from_modules(module, module).freeze()

        assert frozen.lifecycle_contributors == (module,)

    def test_a_contributor_class_registered_as_a_factory_contributes_nothing(self) -> None:
        frozen = DepsRegistry().with_deps(Deps.plain({_CHECKS: _Contributor})).freeze()

        assert frozen.lifecycle_contributors == ()

    def test_a_contributed_step_joins_the_plan_after_the_step_it_requires(self) -> None:
        contributor = _Contributor(steps=(_step("check", requires=("x.client",)),))
        registry = SpecRegistry().freeze()

        runtime = build_runtime(
            contributor,
            lifecycle_steps=_step("pool", provides=("x.client",)),
            specs=registry,
        )

        assert runtime.lifecycle.graph.waves == (("pool",), ("check",))
        assert contributor.seen == [registry]
        # Given the plan as passed, which the contributed step then joins.
        assert [list(plan.graph.steps) for plan in contributor.plans] == [["pool"]]

    @pytest.mark.parametrize("specs", [None, SpecRegistry().freeze()], ids=["none", "registry"])
    def test_each_contributor_receives_the_framework_specs_beside_the_registry(
        self, specs: FrozenSpecRegistry | None
    ) -> None:
        first, second = _Contributor(), _Contributor()

        runtime = build_runtime((first, second, _NamesForzeSpecs()), specs=specs)

        catalogue = runtime.deps.framework_specs
        assert [entry.name for entry in catalogue.entries] == ["trail"]
        assert first.seen == second.seen == [specs]
        # Each method, once per contributor.
        assert first.catalogues == second.catalogues == [catalogue, catalogue]

    async def test_startup_runs_the_contributed_step(self) -> None:
        ran: list[str] = []

        async def _record(ctx: ExecutionContext) -> None:
            ran.append("check")

        runtime = build_runtime(_Contributor(steps=(_step("check", startup=_record),)))

        async with runtime.scope():
            assert ran == ["check"]

    def test_a_contributed_step_with_an_id_the_plan_holds_is_refused(self) -> None:
        with pytest.raises(CoreException, match="check is not unique"):
            build_runtime(_Contributor(steps=(_step("check"),)), lifecycle_steps=_step("check"))


class TestExpectationsNoStepCovers:
    def test_production_refuses_each_one(self) -> None:
        with pytest.raises(CoreException) as caught:
            build_runtime(_Contributor(), posture=_posture())

        assert caught.value.code == POSTURE_REFUSED
        assert "check:a: not checked" in caught.value.summary
        assert "check:b: not checked" in caught.value.summary
        # The refusal says how to accept one, not only how to fix the settings.
        assert "exempt it by its target with Exempt(target=..., reason=...)" in caught.value.summary

    def test_production_refuses_what_a_provider_in_built_deps_expects(self) -> None:
        with pytest.raises(CoreException) as caught:
            build_runtime(deps=Deps.plain({_CHECKS: _Contributor()}), posture=_posture())

        assert caught.value.code == POSTURE_REFUSED
        assert "check:a: not checked" in caught.value.summary

    def test_a_covering_step_meets_its_target_and_only_that_one(self) -> None:
        covering = _step("check", covers=frozenset({"check:a"}))

        with pytest.raises(CoreException) as caught:
            build_runtime(_Contributor(steps=(covering,)), posture=_posture())

        assert "check:a" not in caught.value.summary
        assert "check:b: not checked" in caught.value.summary

    def test_an_exemption_accepts_its_target_and_not_its_neighbour(self) -> None:
        exempt = (Exempt(target="check:a", reason="checked by the deploy job"),)

        with pytest.raises(CoreException) as caught:
            build_runtime(_Contributor(), posture=_posture(exempt=exempt))

        assert "check:a" not in caught.value.summary
        assert "check:b: not checked" in caught.value.summary

        build_runtime(
            _Contributor(),
            posture=_posture(exempt=(*exempt, Exempt(target="check:b", reason="same"))),
        )

    @pytest.mark.parametrize("env", [None, "dev"], ids=["no-posture", "non-production"])
    def test_outside_production_they_are_logged_once(
        self, env: str | None, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        spy = MagicMock()
        monkeypatch.setattr(runtime_module, "logger", spy)

        build_runtime(_Contributor(), posture=None if env is None else _posture(env))

        spy.warning.assert_called_once()
        assert "check:a: not checked" in spy.warning.call_args.args[2]
        assert "check:b: not checked" in spy.warning.call_args.args[2]

    def test_check_wiring_reports_them_from_the_scope_deps(self) -> None:
        runtime = build_runtime(_Contributor())

        report = check_wiring(
            OperationRegistry().freeze(),
            lambda: ExecutionContext(deps=runtime.scope_deps.resolve()),
            posture=_posture(),
        )

        assert sorted(f.target for f in report.findings) == ["check:a", "check:b"]
        assert not report.ok

    def test_an_application_step_meets_them_as_a_contributed_one_does(self) -> None:
        covering = _step("check", covers=frozenset({"check:a", "check:b"}))

        runtime = build_runtime(
            _Contributor(),
            lifecycle_modules=_ModuleOf(covering),
            posture=_posture(),
        )

        assert runtime.scope_deps.posture_findings == ()


@attrs.define(slots=True, frozen=True)
class _ModuleOf:
    step: LifecycleStep

    def __call__(self) -> tuple[LifecycleStep, ...]:
        return (self.step,)
