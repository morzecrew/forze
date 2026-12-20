"""The one decision on a leg, made where its client is created and before it connects."""

from collections.abc import Hashable, Iterable
from typing import TYPE_CHECKING, Any, Final, Protocol, cast, final

import attrs

from forze.application._logger import logger
from forze.base.exceptions import exc
from forze.base.validators import require_bool_flags

from ..deps import DepKey
from .policy import TransportLeg, TransportPolicy, floor_below

if TYPE_CHECKING:
    from .evidence import TransportEvidence

# ----------------------- #

TRANSPORT_REFUSED: Final[str] = "core.transport.refused"
"""Code on a refused leg, so a deployment can tell a transport refusal from any other failure."""

PLAINTEXT: Final[str] = "plaintext transport"
LOCAL_UNDECLARED: Final[str] = "local leg undeclared"
LOCAL_MISMATCH: Final[str] = "declared local leg does not match"
CHAIN_OFF: Final[str] = "certificate verification off"
HOSTNAME_OFF: Final[str] = "hostname verification off"
FLOOR_BELOW: Final[str] = "TLS floor below policy"
UNDETERMINED: Final[str] = "transport security undetermined"
NOT_JUDGED: Final[str] = "transport not judged"

_REPORTED: set[tuple[str, str]] = set()
"""Each ``(target, rule)`` already logged by this process, so a finding is logged once."""


# ....................... #


def _targets(value: Iterable[str]) -> frozenset[str]:
    return frozenset(value)


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class TransportGuard:
    """Judges a leg against the policy, then lets it through, warns, or refuses it.

    The runtime builds one from its posture. Without a posture, and for a client used outside a
    runtime, the default guard reports and never refuses.
    """

    policy: TransportPolicy = attrs.field(factory=TransportPolicy)
    """The floor legs are judged against."""

    production: bool = False
    """The posture's ``is_production``; ``False`` without a posture."""

    exempt: frozenset[str] = attrs.field(factory=frozenset, converter=_targets)
    """The targets the posture exempts, each with a reason."""

    evidence: "TransportEvidence | None" = attrs.field(default=None, eq=False, repr=False)
    """Where each admitted leg's key-exchange evidence goes. The runtime binds one when a crypto
    policy, and with it the evidence ledger, is registered; ``None`` records nothing."""

    def __attrs_post_init__(self) -> None:
        require_bool_flags(self, "production")

        if not isinstance(self.policy, TransportPolicy):
            raise exc.configuration(
                "TransportGuard.policy must be a TransportPolicy.",
                code="transport_policy_declaration",
            )

    # ....................... #

    def findings(self, leg: TransportLeg) -> tuple[str, ...]:
        """The rules *leg* breaks, by name. Pure, and carries no value.

        :param leg: The leg's facts.
        :returns: Rule names, empty when the leg meets the floor.
        """

        policy = self.policy
        declared = policy.local_leg(leg.target)
        local = leg.channel != "tcp"
        rules: list[str] = []

        if not local and leg.encrypted is False:
            rules.append(PLAINTEXT)

        if declared is not None and declared.channel != leg.channel:
            rules.append(LOCAL_MISMATCH)

        # Outside production a plaintext leg on this machine is a developer's own setup.
        if local and leg.encrypted is not True and declared is None and self.production:
            rules.append(LOCAL_UNDECLARED)

        if leg.verifies_chain is False:
            rules.append(CHAIN_OFF)

        if leg.verifies_hostname is False:
            rules.append(HOSTNAME_OFF)

        if leg.min_tls is not None and floor_below(leg.min_tls, policy.min_tls):
            rules.append(FLOOR_BELOW)

        # A local leg that may be plaintext is the declaration's to decide; one that is TLS is
        # held to the same facts as any other.
        if (
            (leg.encrypted is True or not local)
            and leg.encrypted is not False
            and None in (leg.encrypted, leg.verifies_chain, leg.verifies_hostname, leg.min_tls)
        ):
            rules.append(UNDETERMINED)

        return tuple(rules)

    # ....................... #

    def check(self, leg: TransportLeg) -> None:
        """Return, warn, or refuse *leg*, recording no evidence.

        Lets a client re-judge its open legs under a new guard before releasing the old
        guard's evidence, so a refusal changes nothing.

        :raises CoreException: As :meth:`admit` refuses.
        """

        self._decide(leg.target, self.findings(leg))

    def admit(
        self,
        leg: TransportLeg,
        *,
        tenant: Hashable | None = None,
        owner: Hashable | None = None,
    ) -> None:
        """Return, warn, or refuse *leg*, then record its key-exchange evidence where
        :attr:`evidence` is bound.

        :param tenant: For a tenant-routed pool, an opaque key for the tenant's client, which the
            evidence keeps in memory only and the pool hands to :meth:`forget` when it drops the
            client.
        :param owner: For a direct client, an opaque key for the client, which the evidence
            keeps in memory only and the client hands to :meth:`forget` when it closes or
            fails to construct. Ignored when *tenant* is given.
        :raises CoreException: ``configuration``, code ``core.transport.refused``, naming the
            target and the rules and never a value, when the policy enforces, the deployment is
            production and the target is not exempt. Otherwise each finding is logged once per
            target and rule, under ``transport.leg.below_floor``.
        """

        self._decide(leg.target, self.findings(leg))

        if self.evidence is not None:
            self.evidence.admitted(leg, self.policy, tenant=tenant, owner=owner)

    def forget(self, owner: Hashable) -> None:
        """Drop the key-exchange evidence *owner* holds: a tenant key :meth:`admit` was given, or
        a client that admitted its legs or observed its own connections."""

        if self.evidence is not None:
            self.evidence.forget(owner)

    def admit_unjudged(self, target: str) -> None:
        """Return, warn, or refuse a leg no adapter can describe yet, as :meth:`admit` does.

        :param target: The leg's target.
        :raises CoreException: As :meth:`admit`, with the rule ``transport not judged``.
        """

        self._decide(target, (NOT_JUDGED,))

    # ....................... #

    def refuses(self, target: str) -> bool:
        """Whether a finding on *target* refuses it rather than warning."""

        return self.policy.enforce and self.production and target not in self.exempt

    def _decide(self, target: str, rules: tuple[str, ...]) -> None:
        if not rules:
            return

        if self.refuses(target):
            raise exc.configuration(
                f"Transport to {target!r} refused: {', '.join(rules)}. Fix the leg's TLS "
                "settings, exempt it with Exempt(target=..., reason=...), or declare a local "
                "leg with LocalLeg. Values are never shown.",
                code=TRANSPORT_REFUSED,
                details={"target": target, "rules": list(rules)},
            )

        self.report(target, rules)

    def report(self, target: str, rules: tuple[str, ...]) -> None:
        """Log each of *rules* on *target* as a finding that does not refuse, once per target and
        rule in the process, under ``transport.leg.below_floor``.

        For a check that refuses in its own way where :meth:`refuses` says so, such as a request
        refused at the edge, and reports here otherwise.

        :param target: What the finding is on, as an ``Exempt`` names it.
        :param rules: The rules broken, by name.
        """

        for rule in rules:
            if (target, rule) in _REPORTED:
                continue

            _REPORTED.add((target, rule))
            logger.warning(
                "transport.leg.below_floor",
                target=target,
                rule=rule,
                exempt=target in self.exempt,
                enforce=self.policy.enforce,
                production=self.production,
            )


DEFAULT_TRANSPORT_GUARD: Final[TransportGuard] = TransportGuard()
"""The guard a client uses when none was bound: report mode, never refusing."""


def judging_guards(*candidates: object) -> tuple[TransportGuard, ...]:
    """Every distinct guard among *candidates*, in order, for a leg each must admit.

    A candidate that is not a guard is skipped, and one equal to :data:`DEFAULT_TRANSPORT_GUARD`
    too where another is found: it never refuses and asks for nothing, so it cannot stand in for
    one that does.

    :param candidates: Such as the guard a client was opened with, then the scope's.
    :returns: The guards, the first being the one whose policy the leg is built on; the
        default alone where none is found.
    """

    found: list[TransportGuard] = []

    for candidate in candidates:
        if (
            isinstance(candidate, TransportGuard)
            and candidate != DEFAULT_TRANSPORT_GUARD
            and candidate not in found
        ):
            found.append(candidate)

    return tuple(found) or (DEFAULT_TRANSPORT_GUARD,)


# ....................... #

TransportGuardDepKey = DepKey[TransportGuard]("transport.guard")
"""Key the runtime binds its :class:`TransportGuard` under, built from its posture."""


class _Deps(Protocol):
    def exists(self, key: DepKey[Any]) -> bool: ...  # pragma: no cover

    def provide(self, key: DepKey[Any]) -> Any: ...  # pragma: no cover


def transport_guard_of(deps: _Deps) -> TransportGuard:
    """The guard bound in *deps*, or :data:`DEFAULT_TRANSPORT_GUARD` when none is.

    :param deps: A scope's resolved deps, such as ``ctx.deps``.
    :returns: The guard a client created in that scope admits its legs with.
    """

    if deps.exists(TransportGuardDepKey):
        return cast(TransportGuard, deps.provide(TransportGuardDepKey))

    return DEFAULT_TRANSPORT_GUARD
