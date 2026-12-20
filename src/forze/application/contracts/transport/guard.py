"""The one decision on a leg, made where its client is created and before it connects."""

import ssl
from collections.abc import Hashable, Iterable, Iterator
from contextlib import ExitStack, contextmanager
from contextvars import ContextVar
from typing import TYPE_CHECKING, Any, Final, Protocol, cast, final

import attrs

from forze.application._logger import logger
from forze.base.exceptions import exc
from forze.base.validators import require_bool_flags

from ..deps import DepKey
from .kex import kex_capable, runtime_version
from .policy import TlsFloor, TransportLeg, TransportPolicy, floor_below

if TYPE_CHECKING:
    from .evidence import TransportEvidence

# ----------------------- #

BUILDING: ContextVar[Hashable | None] = ContextVar("forze_transport_building", default=None)
"""The pool's source for the tenant whose client is being built, if any."""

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
KEX_UNMET: Final[str] = "key exchange requirement unmet"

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
        context: ssl.SSLContext | None = None,
        alternative: bool = False,
    ) -> None:
        """Return, warn, or refuse *leg*, then record its key-exchange evidence where
        :attr:`evidence` is bound.

        A strict leg (see :meth:`policy_for`) is probed on *context* before this returns, within
        the probe timeout, and refused unless that handshake meets its requirement.

        :param tenant: For a tenant-routed pool, an opaque key for the tenant's client, which the
            evidence keeps in memory only and the pool hands to :meth:`forget` when it drops the
            client.
        :param owner: For a direct client, an opaque key for the client, which the evidence
            keeps in memory only and the client hands to :meth:`forget` when it closes or
            fails to construct. Ignored when *tenant* is given.
        :param context: The context the leg's driver runs its handshakes on, where forze built
            it, from :meth:`policy_for`. A strict leg without one is refused, except a tenant
            pool's first admission, which the tenant's client settles (see
            :func:`building_tenant_client`).
        :param alternative: Whether *leg* is one of several origins the client may run on, tried
            in turn, such as a Kafka bootstrap server: a strict probe of it that completes no
            handshake, a peer down or silent, then leaves no evidence on the target.
        :raises CoreException: ``configuration``, code ``core.transport.refused``, naming the
            target and the rules and never a value, when the policy enforces, the deployment is
            production and the target is not exempt. Otherwise each finding is logged once per
            target and rule, under ``transport.leg.below_floor``.
        """

        self._decide(leg.target, self.findings(leg))

        if self.evidence is None:
            return

        # A test double of the evidence may implement the older ``admitted`` signature.
        from .evidence import TransportEvidence

        if isinstance(self.evidence, TransportEvidence):
            admitted = self.evidence.admitted(
                leg,
                self.policy,
                tenant=tenant,
                owner=owner,
                context=context,
                refusing=self.refuses(leg.target),
                alternative=alternative,
            )

        else:
            admitted = self.evidence.admitted(
                leg,
                self.policy,
                tenant=tenant,
                context=context,
                refusing=self.refuses(leg.target),
                alternative=alternative,
            )

        if not admitted:
            self._decide(leg.target, (KEX_UNMET,))

    def strict_groups(self, target: str) -> tuple[str, ...] | None:
        """The hybrid suite ids a leg under *target* is held to, where it is strict: the crypto
        policy enforces a transport requirement on it, and this guard refuses it. ``None``
        anywhere else, whatever this runtime can hold.

        :param target: The leg's target.
        """

        if self.evidence is None or not self.refuses(target):
            return None

        return self.evidence.strict_groups(target)

    def policy_for(self, target: str) -> TransportPolicy:
        """The policy a leg under *target* builds its driver's context from.

        :attr:`policy` itself, except for a strict leg (see :meth:`strict_groups`). Its copy is
        held to the requirement's hybrid groups and TLS 1.3, so every context it builds is too.

        :param target: The leg's target.
        :returns: The policy.
        """

        groups = self.strict_groups(target)

        # A runtime that cannot hold one builds the policy's own context, which is refused.
        if groups is None or not kex_capable():
            return self.policy

        return attrs.evolve(self.policy, min_tls=TlsFloor.TLS1_3, _kex_groups=groups)

    def require_kex_runtime(self) -> None:
        """Refuse strict key exchange on a runtime that cannot hold a context to groups.

        :raises CoreException: ``configuration``, code ``core.transport.refused``, naming the
            runtime, where the policy enforces in production and the crypto policy enforces a
            transport requirement, but this runtime is not Python 3.15 or later linked against
            OpenSSL 3.5 or later.
        """

        if (
            self.policy.enforce
            and self.production
            and self.evidence is not None
            and self.evidence.enforces_transport
            and not kex_capable()
        ):
            raise exc.configuration(
                "Strict transport key exchange needs Python 3.15 or later linked against "
                f"OpenSSL 3.5 or later; this runtime is {runtime_version()}. Run the crypto "
                "policy in report mode, or leave the transport policy's enforce off, to boot.",
                code=TRANSPORT_REFUSED,
                details={"rules": [KEX_UNMET], "runtime": runtime_version()},
            )

    def forget(self, owner: Hashable) -> None:
        """Drop the key-exchange evidence *owner* holds: a tenant key :meth:`admit` was given, or
        a client that admitted its legs or observed its own connections."""

        if self.evidence is not None:
            self.evidence.forget(owner)

    def forget_admitted(self, owner: Hashable) -> None:
        """Drop the admitted legs *owner* holds, keeping the sources its connections observed."""

        if self.evidence is not None:
            from .evidence import TransportEvidence

            if isinstance(self.evidence, TransportEvidence):
                self.evidence.forget_admitted(owner)

            else:
                self.evidence.forget(owner)

    @contextmanager
    def changing(self, replacement: "TransportGuard") -> Iterator[None]:
        """Undo evidence changes on either guard's registry when the block raises."""

        from .evidence import TransportEvidence

        evidences: list[TransportEvidence] = []

        for guard in (self, replacement):
            evidence = guard.evidence

            if isinstance(evidence, TransportEvidence) and all(
                evidence is not seen for seen in evidences
            ):
                evidences.append(evidence)

        with ExitStack() as stack:
            for evidence in evidences:
                stack.enter_context(evidence.transaction())

            yield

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


@contextmanager
def building_tenant_client(source: Hashable) -> Iterator[None]:
    """While a tenant pool builds the client of *source*, that client's own admission of the
    leg settles the pool's source: under a strict requirement it carries the context the
    client's handshakes run on, which the pool's admission could not.

    :param source: The key the pool admitted the tenant's leg with.
    """

    token = BUILDING.set(source)

    try:
        yield

    finally:
        BUILDING.reset(token)
