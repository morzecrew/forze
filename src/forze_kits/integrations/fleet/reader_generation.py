"""Crypto reader-generation evidence over a fleet: the report key and the startup check.

Each replica publishes its build's :data:`~forze.base.crypto.CRYPTO_READER_GENERATION` in
its fleet report under :data:`CRYPTO_READER_GENERATION_KEY`. Beside the membership step, the
lifecycle check judges the fleet view against the deployment's minimum reader generation: it
passes when every serving member reports a generation at or above the minimum, fails naming
each member below it (or whose report is missing or malformed), and is unknown when no fleet
is wired or its view has no members to judge. Under an enforcing
:class:`~forze.application.contracts.crypto.CryptoPolicy` the findings escalate like other
crypto findings, so a production posture refuses them unless an
:class:`~forze.application.execution.posture.Exempt` names their target.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING, Final, final

import attrs

from forze.application._logger import logger
from forze.application.contracts.crypto import (
    CryptoFinding,
    CryptoPolicy,
    CryptoPolicyDepKey,
)
from forze.application.contracts.execution import LifecycleHook, LifecycleStep
from forze.application.contracts.fleet import FleetDepKey, FleetSpec, FleetView, Report
from forze.application.execution import ProductionPosture, WiringFinding
from forze.application.execution.posture import refuse_findings
from forze.base.crypto import CRYPTO_READER_GENERATION
from forze.base.exceptions import exc
from forze.base.primitives import StrKey

if TYPE_CHECKING:
    from forze.application.execution import ExecutionContext

# ----------------------- #

CRYPTO_READER_GENERATION_KEY: Final = "crypto_reader_generation"
"""The fleet report key carrying this replica's reader generation."""

CRYPTO_READER_GENERATION_REQUIREMENT: Final = "reader_generation"
"""The crypto requirement id this check reports findings under."""

CRYPTO_READER_GENERATION_STEP: Final = "crypto_reader_generation"
"""The default lifecycle step id of the reader-generation check."""

# ....................... #


def _positive_generation(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 1


def _membership_capability(spec: FleetSpec) -> str:
    return f"fleet.membership:{spec.name}"


def crypto_reader_generation_target(member_id: str | None = None) -> str:
    """The wiring target of this check's finding, with or without a named member.

    An :class:`~forze.application.execution.posture.Exempt` names this target to lift a
    strict-policy refusal. The unknown finding (no fleet wired) uses no member suffix; a
    failing finding names the member its component is.

    :param member_id: The member the finding names, or ``None`` for the fleet-level finding.
    :returns: ``crypto:reader_generation`` or ``crypto:reader_generation:<member_id>``.
    """

    target = f"crypto:{CRYPTO_READER_GENERATION_REQUIREMENT}"

    return target if member_id is None else f"{target}:{member_id}"


def crypto_reader_generation_report(
    report: Callable[[], Report] = dict,
    *,
    generation: int = CRYPTO_READER_GENERATION,
) -> Callable[[], Report]:
    """Wrap a fleet report callable so every beat publishes ``crypto_reader_generation``.

    :param report: The application's report callable; its keys are kept except the reader
        generation key, which this wrapper sets.
    :param generation: The reader generation this replica reports; defaults to this build's
        :data:`~forze.base.crypto.CRYPTO_READER_GENERATION`.
    :returns: A callable returning the application's report with the generation key set.
    :raises CoreException: ``configuration`` for a generation that is not an int of at least 1.
    """

    if not _positive_generation(generation):
        raise exc.configuration(
            f"Fleet crypto_reader_generation must be an int of at least 1, got {generation!r}"
        )

    def wrapped() -> Report:
        return {**report(), CRYPTO_READER_GENERATION_KEY: generation}

    return wrapped


def crypto_reader_generation_findings(
    view: FleetView | None,
    *,
    minimum: int,
    requirement: str = CRYPTO_READER_GENERATION_REQUIREMENT,
) -> tuple[CryptoFinding, ...]:
    """Judge *view* against *minimum* and return the findings.

    A ``None`` view (no fleet wired) or an empty view (no member to judge yet) yields one
    ``unknown`` finding (``no_reporter``). Otherwise every serving member is judged (the view's
    members when none is serving): a member whose report lacks a positive integer
    ``crypto_reader_generation``, or reports one below *minimum*, yields one ``fail`` finding
    naming that member in :attr:`CryptoFinding.component` with reason ``parameter_mismatch``.
    When every judged member is at or above *minimum* the result is one ``pass`` finding
    (``satisfied``) with no component.

    :param view: The fleet view, or ``None`` when no fleet is wired.
    :param minimum: The lowest reader generation the deployment requires.
    :param requirement: The requirement id to report under.
    :returns: One pass finding, one unknown finding, or one fail finding per offending member.
    :raises CoreException: ``configuration`` for a minimum that is not an int of at least 1.
    """

    if not _positive_generation(minimum):
        raise exc.configuration(
            f"Minimum reader generation must be an int of at least 1, got {minimum!r}"
        )

    if view is None:
        return (
            CryptoFinding(
                requirement=requirement,
                status="unknown",
                reason="no_reporter",
                component=None,
            ),
        )

    serving = [member for member in view.members if member.state == "serving"]
    judged = serving if serving else list(view.members)

    if not judged:
        return (
            CryptoFinding(
                requirement=requirement,
                status="unknown",
                reason="no_reporter",
                component=None,
            ),
        )

    failures: list[CryptoFinding] = []

    for member in judged:
        value = member.report.get(CRYPTO_READER_GENERATION_KEY)

        if isinstance(value, int) and not isinstance(value, bool) and value >= 1:
            reported: int | None = value
        else:
            reported = None

        if reported is None or reported < minimum:
            failures.append(
                CryptoFinding(
                    requirement=requirement,
                    status="fail",
                    reason="parameter_mismatch",
                    component=member.id,
                )
            )

    if failures:
        return tuple(failures)

    return (
        CryptoFinding(
            requirement=requirement,
            status="pass",
            reason="satisfied",
            component=None,
        ),
    )


# ....................... #


def _wiring_finding(finding: CryptoFinding, policy: CryptoPolicy) -> WiringFinding:
    rule = f"{finding.status}: {finding.reason} under crypto policy {policy.name}"

    return WiringFinding(
        source="crypto",
        target=crypto_reader_generation_target(finding.component),
        rule=rule,
    )


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class _ReaderGenerationStartup(LifecycleHook):
    spec: FleetSpec
    minimum: int
    posture: ProductionPosture | None

    async def __call__(self, ctx: ExecutionContext) -> None:
        route = str(self.spec.name)

        if ctx.deps.resolvable(FleetDepKey, route=route):
            view = await ctx.fleet(self.spec).view()
        else:
            view = None

        findings = crypto_reader_generation_findings(view, minimum=self.minimum)

        for finding in findings:
            target = crypto_reader_generation_target(finding.component)

            if finding.status == "pass":
                logger.info(
                    "Crypto reader generation evidence for fleet %s: %s (%s)",
                    self.spec.name,
                    target,
                    finding.reason,
                )
            else:
                logger.warning(
                    "Crypto reader generation evidence for fleet %s: %s is %s (%s)",
                    self.spec.name,
                    target,
                    finding.status,
                    finding.reason,
                )

        policy = (
            ctx.deps.provide(CryptoPolicyDepKey) if ctx.deps.exists(CryptoPolicyDepKey) else None
        )
        if (
            isinstance(policy, CryptoPolicy)
            and policy.mode == "enforce"
            and (
                escalated := tuple(
                    _wiring_finding(finding, policy)
                    for finding in findings
                    if finding.status in ("fail", "unknown")
                )
            )
        ):
            if self.posture is not None:
                self.posture.enforce(escalated)
            else:
                refuse_findings(escalated)


def crypto_reader_generation_lifecycle_step(
    spec: FleetSpec,
    *,
    minimum: int,
    posture: ProductionPosture | None = None,
    depends_on: tuple[StrKey, ...] = (),
    step_id: StrKey = CRYPTO_READER_GENERATION_STEP,
) -> LifecycleStep:
    """The startup check beside the fleet membership step: judge the fleet's reader evidence.

    At startup the step reads the fleet *spec* names (no view when no fleet is wired) and
    reports a :class:`~forze.application.contracts.crypto.CryptoFinding`: ``pass`` when every
    serving member is at or above *minimum*, ``fail`` naming each member below it (or whose
    report is missing or malformed), and ``unknown`` when no fleet is wired or its view has no
    members to judge. When the fleet membership step is wired too, this step runs after its
    first beat. Under a :class:`~forze.application.contracts.crypto.CryptoPolicy` in
    ``enforce`` mode the failing and unknown findings become wiring findings and a production
    *posture* refuses them unless an :class:`~forze.application.execution.posture.Exempt` names
    their target (see :func:`crypto_reader_generation_target`); without a posture they are
    refused directly.

    :param spec: The fleet whose members' reports are judged.
    :param minimum: The lowest reader generation the deployment requires; the value configured
        as ``CryptoDepsModule(min_reader_generation=...)``.
    :param posture: The deployment's production posture, carrying any :class:`Exempt` for the
        check's targets and the environment it applies in.
    :param depends_on: Steps that must shut down after this one.
    :param step_id: The step's id.
    :returns: The lifecycle step.
    :raises CoreException: ``configuration`` for a minimum that is not an int of at least 1.
    """

    if not _positive_generation(minimum):
        raise exc.configuration(
            f"Minimum reader generation must be an int of at least 1, got {minimum!r}"
        )

    return LifecycleStep(
        id=step_id,
        startup=_ReaderGenerationStartup(spec=spec, minimum=minimum, posture=posture),
        depends_on=depends_on,
        after=(_membership_capability(spec),),
    )
