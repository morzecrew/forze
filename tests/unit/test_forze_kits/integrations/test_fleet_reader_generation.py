"""RFC 0105 P3: fleet crypto_reader_generation report evidence and its lifecycle check."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from pydantic import BaseModel

from forze.application.contracts.crypto import (
    CRYPTO_READER_GENERATION,
    CryptoPolicy,
    CryptoPolicyDepKey,
)
from forze.application.contracts.fleet import (
    FleetDepKey,
    FleetSpec,
    FleetView,
    Member,
)
from forze.application.execution import Deps, Exempt, ProductionPosture, build_runtime
from forze.application.execution.posture import POSTURE_REFUSED
from forze.base.exceptions import CoreException
from forze.base.primitives import utcnow
from forze_kits.integrations.fleet import (
    CRYPTO_READER_GENERATION_KEY,
    crypto_reader_generation_findings,
    crypto_reader_generation_lifecycle_step,
    crypto_reader_generation_report,
    crypto_reader_generation_target,
    fleet_membership_lifecycle_step,
)
from forze_mock.adapters import MockFleetAdapter
from forze_mock.state import MockState

pytestmark = pytest.mark.unit

# ----------------------- #

SPEC = FleetSpec(name="gateways", ttl=timedelta(seconds=2))
EVERY = timedelta(milliseconds=20)
KEY = CRYPTO_READER_GENERATION_KEY


class _Settings(BaseModel):
    env: str = "prod"


def _posture(*exempt: str) -> ProductionPosture:
    return ProductionPosture(
        settings=_Settings(),
        environment="env",
        non_production=frozenset({"dev"}),
        exempt=tuple(Exempt(target=target, reason="outside the fleet") for target in exempt),
    )


def _adapter(state: MockState) -> MockFleetAdapter:
    return MockFleetAdapter(spec=SPEC, state=state, namespace=str(SPEC.name))


def _member(
    member_id: str,
    *,
    state: str = "serving",
    report: dict[str, Any] | None = None,
) -> Member:
    return Member(
        id=member_id,
        state=state,  # type: ignore[arg-type]
        since=utcnow(),
        report=report or {},
    )


def _view(*members: Member) -> FleetView:
    return FleetView(members=members, at=utcnow())


def _runtime(
    state: MockState,
    *,
    minimum: int = 2,
    policy: CryptoPolicy | None = None,
    posture: ProductionPosture | None = None,
    fleet_wired: bool = True,
    routed_fleet: bool = False,
    step_posture: bool = True,
):
    deps: dict[Any, Any] = {}

    if fleet_wired and not routed_fleet:
        deps[FleetDepKey] = lambda _ctx, spec: MockFleetAdapter(
            spec=spec, state=state, namespace=str(spec.name)
        )

    if policy is not None:
        deps[CryptoPolicyDepKey] = policy

    registration = Deps.plain(deps)

    if fleet_wired and routed_fleet:
        registration = registration.merge(
            Deps.routed(
                {
                    FleetDepKey: {
                        str(SPEC.name): lambda _ctx, spec: MockFleetAdapter(
                            spec=spec, state=state, namespace=str(spec.name)
                        )
                    }
                }
            )
        )

    return build_runtime(
        deps=registration,
        posture=posture,
        lifecycle_steps=(
            crypto_reader_generation_lifecycle_step(
                SPEC,
                minimum=minimum,
                posture=posture if step_posture else None,
            ),
        ),
    )


def _code(info: pytest.ExceptionInfo[CoreException]) -> str | None:
    return info.value.code


# ....................... #


class TestFindings:
    def test_pass_when_every_serving_member_is_at_or_above_the_minimum(self) -> None:
        findings = crypto_reader_generation_findings(
            _view(
                _member("a", report={KEY: 2}),
                _member("b", report={KEY: 3}),
            ),
            minimum=2,
        )

        assert [(f.status, f.reason, f.component) for f in findings] == [
            ("pass", "satisfied", None)
        ]

    def test_fail_names_every_member_below_the_minimum(self) -> None:
        findings = crypto_reader_generation_findings(
            _view(
                _member("a", report={KEY: 2}),
                _member("old", report={KEY: 1}),
                _member("stale", report={KEY: 1}),
            ),
            minimum=2,
        )

        assert [(f.status, f.component) for f in findings] == [
            ("fail", "old"),
            ("fail", "stale"),
        ]

    def test_a_draining_member_is_ignored_while_another_member_serves(self) -> None:
        findings = crypto_reader_generation_findings(
            _view(
                _member("a", report={KEY: 2}),
                _member("old", state="draining", report={KEY: 1}),
            ),
            minimum=2,
        )

        assert findings[0].status == "pass"

    def test_a_starting_member_is_judged_when_nobody_serves_yet(self) -> None:
        findings = crypto_reader_generation_findings(
            _view(_member("a", state="starting", report={KEY: 1})),
            minimum=2,
        )

        assert [(f.status, f.component) for f in findings] == [("fail", "a")]

    def test_unknown_when_no_fleet_is_wired(self) -> None:
        findings = crypto_reader_generation_findings(None, minimum=2)

        assert [(f.status, f.reason, f.component) for f in findings] == [
            ("unknown", "no_reporter", None)
        ]

    def test_unknown_when_the_wired_view_has_no_members(self) -> None:
        findings = crypto_reader_generation_findings(_view(), minimum=2)

        assert [(f.status, f.reason, f.component) for f in findings] == [
            ("unknown", "no_reporter", None)
        ]

    @pytest.mark.parametrize(
        "report",
        [
            {},
            {KEY: "2"},
            {KEY: 2.0},
            {KEY: True},
            {KEY: 0},
            {KEY: -1},
            {KEY: None},
        ],
        ids=["missing", "text", "float", "bool", "zero", "negative", "none"],
    )
    def test_a_missing_or_malformed_member_report_fails_never_passes(
        self, report: dict[str, Any]
    ) -> None:
        findings = crypto_reader_generation_findings(
            _view(_member("bad", report=report)), minimum=2
        )

        assert [(f.status, f.component) for f in findings] == [("fail", "bad")]

    @given(
        st.one_of(
            st.integers(min_value=-5, max_value=5),
            st.floats(allow_nan=False, allow_infinity=False),
            st.booleans(),
            st.text(max_size=3),
        )
    )
    @settings(max_examples=50, deadline=None)
    def test_hostile_report_values_never_pass_below_the_minimum(self, value: Any) -> None:
        findings = crypto_reader_generation_findings(
            _view(_member("m", report={KEY: value})), minimum=2
        )
        valid = isinstance(value, int) and not isinstance(value, bool) and value >= 2

        assert findings[0].status == ("pass" if valid else "fail")

    def test_a_malformed_minimum_is_refused(self) -> None:
        for bad in (0, -1, True, "2", 2.0):
            with pytest.raises(CoreException) as caught:
                crypto_reader_generation_findings(None, minimum=bad)  # type: ignore[arg-type]

            assert _code(caught) is None or _code(caught)  # configuration


# ....................... #


class TestReport:
    def test_the_report_carries_the_build_reader_generation(self) -> None:
        report = crypto_reader_generation_report(lambda: {"load": 3})

        assert report() == {"load": 3, KEY: CRYPTO_READER_GENERATION}

    def test_the_membership_step_publishes_the_reader_generation_by_default(
        self,
    ) -> None:
        import asyncio

        state = MockState()
        runtime = build_runtime(
            deps=Deps.plain(
                {
                    FleetDepKey: lambda _ctx, spec: MockFleetAdapter(
                        spec=spec, state=state, namespace=str(spec.name)
                    )
                }
            ),
            lifecycle_steps=fleet_membership_lifecycle_step(SPEC, every=EVERY, member_id="me"),
            drain_timeout=timedelta(0),
        )

        async def hold() -> FleetView:
            async with runtime.scope():
                return await _adapter(state).view()

        view = asyncio.run(hold())
        me = next(m for m in view.members if m.id == "me")

        assert me.report[KEY] == CRYPTO_READER_GENERATION

    def test_the_membership_step_can_omit_the_reader_generation(self) -> None:
        import asyncio

        state = MockState()
        runtime = build_runtime(
            deps=Deps.plain(
                {
                    FleetDepKey: lambda _ctx, spec: MockFleetAdapter(
                        spec=spec, state=state, namespace=str(spec.name)
                    )
                }
            ),
            lifecycle_steps=fleet_membership_lifecycle_step(
                SPEC, every=EVERY, member_id="me", reader_generation=None
            ),
            drain_timeout=timedelta(0),
        )

        async def hold() -> FleetView:
            async with runtime.scope():
                return await _adapter(state).view()

        view = asyncio.run(hold())
        me = next(m for m in view.members if m.id == "me")

        assert KEY not in me.report

    def test_a_malformed_generation_is_refused(self) -> None:
        with pytest.raises(CoreException):
            crypto_reader_generation_report(generation=0)

        with pytest.raises(CoreException):
            crypto_reader_generation_report(generation=True)  # type: ignore[arg-type]


# ....................... #


class TestLifecycleCheck:
    async def test_pass_boots_under_a_strict_policy(self) -> None:
        state = MockState()
        adapter = _adapter(state)
        await adapter.beat("a", "serving", {KEY: 2})
        await adapter.beat("b", "serving", {KEY: 2})

        runtime = _runtime(
            state,
            policy=CryptoPolicy(name="app/1", mode="enforce"),
            posture=_posture(),
        )

        async with runtime.scope():
            pass

    async def test_a_routed_fleet_registration_is_read_and_passes_under_a_strict_policy(
        self,
    ) -> None:
        state = MockState()
        adapter = _adapter(state)
        await adapter.beat("a", "serving", {KEY: 2})
        await adapter.beat("b", "serving", {KEY: 2})

        runtime = _runtime(
            state,
            policy=CryptoPolicy(name="app/1", mode="enforce"),
            posture=_posture(),
            routed_fleet=True,
        )

        async with runtime.scope():
            pass

    async def test_fail_refuses_naming_the_member_and_an_exempt_lifts_it(self) -> None:
        state = MockState()
        adapter = _adapter(state)
        await adapter.beat("a", "serving", {KEY: 2})
        await adapter.beat("old", "serving", {KEY: 1})

        policy = CryptoPolicy(name="app/1", mode="enforce")
        runtime = _runtime(state, policy=policy, posture=_posture())

        with pytest.raises(CoreException) as caught:
            async with runtime.scope():
                pass

        target = crypto_reader_generation_target("old")
        assert target == "crypto:reader_generation:old"
        assert _code(caught) == POSTURE_REFUSED
        assert target in caught.value.summary

        exempted = _runtime(state, policy=policy, posture=_posture(target))

        async with exempted.scope():
            pass

    async def test_unknown_with_no_fleet_wired_refuses_and_an_exempt_lifts_it(self) -> None:
        state = MockState()
        policy = CryptoPolicy(name="app/1", mode="enforce")
        runtime = _runtime(state, policy=policy, posture=_posture(), fleet_wired=False)

        with pytest.raises(CoreException) as caught:
            async with runtime.scope():
                pass

        target = crypto_reader_generation_target()
        assert target == "crypto:reader_generation"
        assert _code(caught) == POSTURE_REFUSED
        assert target in caught.value.summary

        exempted = _runtime(state, policy=policy, posture=_posture(target), fleet_wired=False)

        async with exempted.scope():
            pass

    async def test_an_empty_wired_view_refuses_and_an_exempt_lifts_it(self) -> None:
        state = MockState()
        policy = CryptoPolicy(name="app/1", mode="enforce")
        runtime = _runtime(state, policy=policy, posture=_posture())

        with pytest.raises(CoreException) as caught:
            async with runtime.scope():
                pass

        assert _code(caught) == POSTURE_REFUSED
        assert crypto_reader_generation_target() in caught.value.summary

        exempted = _runtime(
            state,
            policy=policy,
            posture=_posture(crypto_reader_generation_target()),
        )

        async with exempted.scope():
            pass

    async def test_the_check_runs_after_the_membership_step_when_both_are_wired(self) -> None:
        state = MockState()
        policy = CryptoPolicy(name="app/1", mode="enforce")
        runtime = build_runtime(
            deps=Deps.plain(
                {
                    FleetDepKey: lambda _ctx, spec: MockFleetAdapter(
                        spec=spec, state=state, namespace=str(spec.name)
                    ),
                    CryptoPolicyDepKey: policy,
                }
            ),
            posture=_posture(),
            lifecycle_steps=(
                fleet_membership_lifecycle_step(SPEC, every=EVERY, member_id="me"),
                crypto_reader_generation_lifecycle_step(
                    SPEC,
                    minimum=CRYPTO_READER_GENERATION,
                    posture=_posture(),
                ),
            ),
            drain_timeout=timedelta(0),
        )

        async with runtime.scope():
            pass

    async def test_unknown_without_a_posture_refuses_under_a_strict_policy(self) -> None:
        runtime = _runtime(
            MockState(),
            policy=CryptoPolicy(name="app/1", mode="enforce"),
            fleet_wired=False,
        )

        with pytest.raises(CoreException) as caught:
            async with runtime.scope():
                pass

        assert _code(caught) == POSTURE_REFUSED

    async def test_a_report_mode_policy_only_logs_a_failing_member(self) -> None:
        state = MockState()
        await _adapter(state).beat("old", "serving", {KEY: 1})
        runtime = _runtime(
            state,
            policy=CryptoPolicy(name="app/1", mode="report"),
            posture=_posture(),
        )

        async with runtime.scope():
            pass

    def test_a_malformed_minimum_is_refused_at_construction(self) -> None:
        for bad in (0, -1, True, "2", 2.0):
            with pytest.raises(CoreException):
                crypto_reader_generation_lifecycle_step(SPEC, minimum=bad)  # type: ignore[arg-type]
