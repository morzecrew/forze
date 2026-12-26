"""Key-exchange evidence for every leg a guard admits, folded into one record per target.

Report mode: a leg's own handshakes are left as they are. A leg whose driver takes a context
forze builds is probed on a separate context held to hybrid groups, with no application bytes
written; any other leg is recorded as unobservable. Each target keeps one record in the crypto
evidence ledger, folded from every source that observed it, the least favourable fact winning.

Strict: a leg the crypto policy enforces a transport requirement on, where the guard refuses,
runs on a context held to the permitted hybrid groups, and is probed on that same context before
its client connects. Only that handshake passing admits it.
"""

import contextvars
import functools
import socket
import ssl
import threading
from collections import Counter
from collections.abc import Callable, Hashable, Iterator
from contextlib import contextmanager
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Final, cast, final

import attrs

from forze.application._logger import logger
from forze.base.crypto import CryptoPurpose, SuiteId
from forze.base.exceptions import CoreException
from forze.base.primitives import monotonic, utcnow

# The submodule, not the package: the package reaches back here through tenancy.
from ..crypto.assurance import (
    CryptoEvidence,
    CryptoPolicy,
    CryptoRequirement,
    CryptoScope,
    EvidenceLevel,
    Limitation,
    assess,
)
from .guard import BUILDING
from .kex import (
    DEFAULT_PROBE_GROUPS,
    HYBRID_GROUPS,
    KexObservation,
    handshake_observation,
    held_groups,
    kex_capable,
    opportunistic,
    runtime_version,
)
from .policy import TransportLeg, TransportPolicy

if TYPE_CHECKING:
    from ..crypto.ports import CryptoEvidenceLedgerPort

# ----------------------- #

PROBE_TIMEOUT: Final[float] = 5.0
"""Seconds a probe's TCP connect and handshake share, apart from the driver's own timeouts. A
strict admission waits no longer than this for its probe, name lookup included."""

MAX_ORIGINS: Final[int] = 256
"""Origins tracked per target; past it none is added, and the record says ``not_verified``."""

_REFUSED: Final = frozenset(
    {
        "SSLV3_ALERT_HANDSHAKE_FAILURE",
        "TLSV1_ALERT_PROTOCOL_VERSION",
        "TLSV1_ALERT_INSUFFICIENT_SECURITY",
        "NO_SUITABLE_KEY_SHARE",
        "UNSUPPORTED_PROTOCOL",
    }
)
"""Handshake failures that mean the peer accepts none of the groups offered, or no TLS 1.3."""

Origin = tuple[str, int | None]
_SourceKey = tuple[Hashable, ...]
"""``(owner, kind, origin)``, and for a connection its outcome after them."""
_MISSING: Final = object()

# ....................... #


def probe_handshake(
    host: str, port: int, context: ssl.SSLContext, timeout: float, *, enforced: bool = False
) -> KexObservation:
    """Open TCP to *host*:*port*, complete a TLS 1.3 handshake on *context*, and close. Nothing
    is written but the handshake: no request, no credential.

    :param context: The probe's context. Its minimum version is set to TLS 1.3, which a
        context from ``client_context(groups=...)`` already holds.
    :param enforced: Whether *context* is the one the leg's driver runs on, held to permitted
        hybrid groups: only then can the handshake back a pass.
    :returns: What the handshake showed; ``failed`` where the peer refused it, or where its
        certificate did not verify on an *enforced* context; ``not_run`` with ``not_verified``
        where it timed out, could not connect, or did not verify on any other.
    """

    # Key exchange is only measured on TLS 1.3; stated here, where the socket is wrapped.
    context.minimum_version = ssl.TLSVersion.TLSv1_3
    deadline = monotonic() + timeout

    try:
        with socket.create_connection((host, port), timeout=timeout) as raw:
            raw.settimeout(max(deadline - monotonic(), 0.001))

            with context.wrap_socket(raw, server_hostname=host) as tls:
                return handshake_observation(tls, at=utcnow(), enforced=enforced)

    except ssl.SSLCertVerificationError:
        # A peer whose certificate does not verify, or names another host, fell short of what
        # a strict leg's own context requires; a report-mode probe settles nothing from it.
        if enforced:
            return KexObservation(
                verification="failed",
                limitations=frozenset({"not_verified"}),
                observed_at=utcnow(),
            )

    except ssl.SSLError as error:
        if error.reason in _REFUSED:
            return KexObservation(verification="failed", observed_at=utcnow())

    except OSError:
        pass

    return _unsettled()


_IN_FLIGHT: Final[dict[Origin, threading.Thread]] = {}
"""The strict probe running to each origin, which a later admission there waits on."""

_IN_FLIGHT_LOCK: Final = threading.Lock()


def _probe_within(
    host: str, port: int, context: ssl.SSLContext, timeout: float, *, enforced: bool
) -> KexObservation:
    """:func:`probe_handshake` in a thread of its own, waited for no longer than *timeout*, so a
    slow name lookup is held to it too. A probe past it is left to its daemon thread.

    One runs to an origin at a time: while one is in flight, a later call waits on it within its
    own *timeout*, and then probes, or is left unsettled as a timeout is.
    """

    origin: Origin = (host, port)
    deadline = monotonic() + timeout
    result: list[KexObservation] = []

    def run() -> None:
        try:
            result.append(probe_handshake(host, port, context, timeout, enforced=enforced))

        finally:
            with _IN_FLIGHT_LOCK:
                if _IN_FLIGHT.get(origin) is threading.current_thread():
                    del _IN_FLIGHT[origin]

    thread = threading.Thread(
        target=contextvars.copy_context().run,
        args=(run,),
        name=f"transport-probe:{host}",
        daemon=True,
    )

    while True:
        if monotonic() >= deadline:
            return _unsettled()

        with _IN_FLIGHT_LOCK:
            running = _IN_FLIGHT.get(origin)

            if running is None:
                try:
                    thread.start()

                except RuntimeError:
                    return _unsettled()

                _IN_FLIGHT[origin] = thread
                break

        running.join(max(deadline - monotonic(), 0))

        if running.is_alive():
            return _unsettled()

    thread.join(max(deadline - monotonic(), 0))

    return result[0] if result else _unsettled()


# ....................... #


@attrs.define(slots=True, kw_only=True, eq=False)
class _Source:
    observation: KexObservation | None = None
    build: Callable[[], ssl.SSLContext] | None = None
    """Builds the probe's context, for a source a probe renews."""
    context: ssl.SSLContext | None = None
    """The context it built, which each probe of the source reuses; for a strict admission
    refused before any probe, the context it brought."""
    host: str = ""
    port: int = 0
    probing: bool = False
    enforced: bool = False
    """Whether :attr:`context` is the one the leg's driver runs on, held to its groups."""
    passed_at: datetime | None = None
    """When a handshake on the driver's own context last met the leg's requirement."""
    retained: bool = False
    """Whether a closed client left this connection source to age out at its TTL."""


@attrs.define(slots=True, kw_only=True, eq=False)
class _Target:
    scope: CryptoScope
    implementation: str
    routed: bool
    generation: object = attrs.field(factory=object)
    sources: dict[_SourceKey, _Source] = attrs.field(factory=dict[_SourceKey, _Source])
    overflow: bool = False
    lapses_at: datetime | None = None
    """When its last record lapses, and renewal folds it again."""


@attrs.define(slots=True)
class _TargetImage:
    """One target's existence, generation and facts at a write."""

    existed: bool = False
    generation: object | None = None
    scope: CryptoScope = CryptoScope.DEPLOYMENT
    implementation: str = ""
    routed: bool = False
    overflow: bool = False
    lapses_at: datetime | None = None


@attrs.define(slots=True)
class _TargetWrite:
    """A target transition recorded at write time."""

    old: _TargetImage
    written: _TargetImage
    generation: object | None = None


@attrs.define(slots=True)
class _FieldWrite:
    """A mutable target field's value recorded at write time."""

    old: object
    written: object
    generation: object | None


@attrs.define(slots=True)
class _SourceWrite:
    """A source entry's value and target generation recorded at write time."""

    old: object
    old_generation: object
    written: object
    generation: object


@attrs.define(slots=True)
class _Transaction:
    """What one thread's evidence changes touched, so a rollback undoes only those."""

    start_epochs: dict[str, int] = attrs.field(factory=dict[str, int])
    owned_generations: set[object] = attrs.field(factory=set[object])
    """Target generations this transaction created; its own recreations keep the outer
    pre-image, while a foreign replacement's pre-image replaces a stale one."""
    targets: dict[str, _TargetWrite] = attrs.field(factory=dict[str, _TargetWrite])
    fields: dict[tuple[str, str], _FieldWrite] = attrs.field(
        factory=dict[tuple[str, str], _FieldWrite]
    )
    sources: dict[tuple[str, _SourceKey], _SourceWrite] = attrs.field(
        factory=dict[tuple[str, _SourceKey], _SourceWrite]
    )
    dirty: dict[str, bool] = attrs.field(factory=dict[str, bool])
    logged: set[tuple[str, str, str, str]] = attrs.field(factory=set[tuple[str, str, str, str]])


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, eq=False)
class TransportEvidence:
    """Key-exchange evidence for the legs one guard admits, recorded in the crypto evidence
    ledger as one :class:`~forze.application.contracts.crypto.CryptoEvidence` per target.

    The runtime binds one with a crypto policy, whose ledger it records into and whose
    ``evidence_ttl`` its observations live for. It never refuses anything.
    """

    ledger: "CryptoEvidenceLedgerPort"
    """Where each target's record goes."""

    policy: CryptoPolicy
    """The policy whose transport requirements choose a probe's groups, and whose findings on
    each record are logged once."""

    probe_timeout: float = PROBE_TIMEOUT
    """Seconds a probe's connect and handshake share."""

    _lock: threading.RLock = attrs.field(factory=threading.RLock, init=False)
    _targets: dict[str, _Target] = attrs.field(factory=dict[str, _Target], init=False)
    _threads: set[threading.Thread] = attrs.field(factory=set[threading.Thread], init=False)
    _logged: set[tuple[str, str, str, str]] = attrs.field(
        factory=set[tuple[str, str, str, str]], init=False
    )
    _idle: list[Callable[[], None]] = attrs.field(factory=list[Callable[[], None]], init=False)
    _ledger_epochs: dict[str, int] = attrs.field(factory=dict[str, int], init=False)
    _txn_local: threading.local = attrs.field(factory=threading.local, init=False)

    # ....................... #

    def admitted(
        self,
        leg: TransportLeg,
        transport: TransportPolicy,
        *,
        tenant: Hashable | None = None,
        owner: Hashable | None = None,
        context: ssl.SSLContext | None = None,
        refusing: bool = False,
        alternative: bool = False,
    ) -> bool:
        """Record *leg*, admitted under *transport*.

        In report mode, probe it in the background on a context of its own held to hybrid
        groups where its driver takes a context forze builds, else record it as unobservable;
        once per source. A strict leg (see :meth:`strict_groups`) is probed now on *context*,
        within :attr:`probe_timeout`, and judged on that handshake alone, unless the same
        context passed within the evidence TTL; a tenant pool's admission with no context
        leaves its source for the tenant's client to settle.

        :param tenant: For a tenant-routed pool, an opaque key for the tenant's client, kept in
            memory only; ``None`` for a deployment's own client.
        :param owner: For a direct client, an opaque key for the client that admitted the leg,
            kept in memory only and handed to :meth:`forget` when it closes or fails to
            construct; ``None`` keeps the source ownerless. Ignored when *tenant* is given.
        :param context: The context the driver's handshakes run on, where forze built it.
        :param refusing: Whether the guard refuses a finding on the leg's target, which a
            strict requirement needs.
        :param alternative: Whether the leg is one of several origins the client may run on,
            tried in turn, such as a bootstrap server: a strict probe of it that completes no
            handshake then leaves no fact on the target.
        :returns: ``False`` only for a strict leg whose own handshake does not meet its
            requirement, which the guard then refuses.
        """

        declared = leg.channel != "tcp" and transport.local_leg(leg.target) is not None

        # A plaintext leg has no key exchange: the transport floor's findings cover it.
        if leg.encrypted is False and not declared:
            return True

        origin: Origin = (leg.host or "", leg.port)
        route = "local_gateway" if declared else "proxied" if leg.proxied else None
        building = BUILDING.get()

        with self._lock:
            target = self._targets.get(leg.target)

            if target is None:
                target = _Target(
                    scope=CryptoScope.DEPLOYMENT if tenant is None else CryptoScope.TENANT_STORAGE,
                    implementation=leg.stack,
                    routed=tenant is not None,
                )
                self._targets[leg.target] = target
                self._journal_target(
                    leg.target,
                    _TargetImage(),
                    self._image(target),
                    target.generation,
                )

            groups = self.strict_groups(leg.target) if refusing else None

            # A tenant's own client admits its leg again: the pool already recorded it, and
            # only the client being built for that source can settle it.
            if tenant is None and target.routed:
                if building is not None and (
                    (building, "leg", origin) in target.sources
                    # Another origin the client tries while it is built, such as a later
                    # bootstrap server: the build's own, and forgotten with it.
                    or (groups is not None and any(key[0] == building for key in target.sources))
                ):
                    tenant = building

                # Any other admission under the pool's target is a strict leg's own, judged on
                # the context it brings: a built tenant client's own, to whatever origin, is that
                # tenant's source, and goes when the pool drops the client.
                elif groups is None:
                    return True

                else:
                    tenant = next(
                        (
                            key[0]
                            for key, source in target.sources.items()
                            if context is not None and source.context is context
                        ),
                        None,
                    )

            key: _SourceKey = (tenant if tenant is not None else owner, "leg", origin)

            if groups is not None:
                settled = self._strict(leg, target, key, route, context, groups, pool=tenant)

                if isinstance(settled, bool):
                    return settled

                probe, driver_context = settled

            elif key in target.sources:
                return True

            elif not self._room(leg.target, target, origin):
                self._refold(leg.target, target)
                return True

            elif (
                route is not None
                or not leg.accepts_context
                or leg.encrypted is not True
                or leg.stack != "python-ssl"
                or leg.host is None
                or leg.port is None
                or not kex_capable()
            ):
                self._put_source(leg.target, target, key, _Source(observation=_unobservable(route)))
                self._refold(leg.target, target)
                return True

            else:
                build = functools.partial(
                    transport.client_context,
                    driver_default=leg.driver_default,
                    groups=self._groups(leg.target, target.scope),
                )
                source = _Source(build=build, host=leg.host, port=leg.port)
                self._put_source(leg.target, target, key, source)
                self._refold(leg.target, target)
                self._probe(leg.target, key, source)
                return True

        # Outside the lock: the caller waits for the handshake, which nothing else does.
        observation = _probe_within(
            probe.host, probe.port, driver_context, self.probe_timeout, enforced=True
        )

        with self._lock:
            probe.probing = False
            entry = self._targets.get(leg.target)
            passed = self._passes(leg.target, target, observation)

            if entry is not None and entry.sources.get(key) is probe:
                # One of several origins the client may run on, that completed no handshake,
                # observed nothing the client will run on: it holds no fact, and is kept only
                # as the admission's place, which a build and its pool read.
                if alternative and not observation.handshake:
                    probe.observation = probe.passed_at = None

                    if all(each.observation is None for each in entry.sources.values()):
                        self._set_lapses_at(leg.target, entry, None)
                        self._invalidate_record(leg.target)

                    else:
                        self._refold(leg.target, entry)

                else:
                    probe.observation = observation
                    probe.passed_at = observation.observed_at if passed else None
                    self._refold(leg.target, entry)

        return passed

    def holds(self, owner: Hashable, leg: TransportLeg) -> bool:
        """Whether *owner*, a tenant pool's source, admitted *leg*: only such a leg can be
        confirmed, since an admission it never made would read as the pool's first.
        """

        with self._lock:
            entry = self._targets.get(leg.target)

            return entry is not None and (owner, "leg", (leg.host or "", leg.port)) in entry.sources

    def shortfall(self, target: str, origin: Origin, context: ssl.SSLContext) -> str | None:
        """What the latest admission to *origin* under *target* on *context* showed short of a
        pass: ``failed`` where the peer refused the handshake or its certificate, else its
        limitation, such as ``not_verified`` for a handshake that did not complete in time.

        :param context: The context the admission brought, which only its own client holds, so
            another client's admission to the same origin is never read.
        :returns: The shortfall, or ``None`` where no such admission is held, or it showed none
            or no fact.
        """

        with self._lock:
            entry = self._targets.get(target)
            observations = [
                source.observation
                for key, source in (entry.sources.items() if entry is not None else ())
                if key[1:3] == ("leg", origin)
                and source.context is context
                and source.observation is not None
            ]

        latest = max(observations, key=lambda each: each.observed_at, default=None)

        if latest is None:
            return None

        if latest.verification == "failed":
            return "failed"

        return min(latest.limitations, default=None)

    # ....................... #

    @property
    def enforces_transport(self) -> bool:
        """Whether the policy enforces any transport requirement, which makes the legs it
        selects strict wherever the guard refuses."""

        return self.policy.mode == "enforce" and any(
            requirement.purpose is CryptoPurpose.TRANSPORT
            for requirement in self.policy.requirements
        )

    def strict_groups(self, target: str, *, routed: bool | None = None) -> tuple[str, ...] | None:
        """The hybrid groups a leg under *target* is held to, where the policy enforces a
        transport requirement that selects it; ``None`` for any other leg.

        The guard asks only where it refuses the target's findings: in production, with the
        transport policy enforcing, for a target not exempt.

        :param routed: Whether the leg is a tenant pool's; ``None`` reads it from what was
            admitted under *target* so far.
        """

        if self.policy.mode != "enforce":
            return None

        with self._lock:
            known = self._targets.get(target)

        if routed is None:
            routed = known is not None and known.routed

        scope = CryptoScope.TENANT_STORAGE if routed else CryptoScope.DEPLOYMENT

        if not any(_selects(req, target, scope) for req in self.policy.requirements):
            return None

        return self._groups(target, scope)

    def _strict(
        self,
        leg: TransportLeg,
        target: _Target,
        key: _SourceKey,
        route: str | None,
        context: ssl.SSLContext | None,
        groups: tuple[str, ...],
        *,
        pool: Hashable | None,
    ) -> "bool | tuple[_Source, ssl.SSLContext]":
        """Under the lock: settle a strict leg without a handshake, or hand back the source to
        probe and the driver's own context to probe it on."""

        name = leg.target
        held = target.sources.get(key)

        # The pool confirms its tenant's source on the context the tenant's client brought,
        # probed again where the client's start outlasted its pass.
        if context is None and pool is not None and held is not None and held.enforced:
            context = held.context

        if held is None and not self._room(name, target, (leg.host or "", leg.port)):
            self._refold(name, target)
            return False

        # A driver that cannot anchor its handshake to this context is not validated by it,
        # even where the same origin holds a fresh pass on another admission. A tenant pool's
        # legs are settled on the context its client's own admission brings.
        if pool is None and not leg.accepts_context:
            self._put_source(
                name,
                target,
                key,
                _Source(observation=_unobservable(route), context=context),
            )
            self._refold(name, target)
            return False

        # A fresh pass on this very context: the driver's connections are held to it.
        if (
            held is not None
            and held.enforced
            and held.passed_at is not None
            and held.passed_at + self.policy.evidence_ttl > utcnow()
            and held.context is context
        ):
            return True

        if (
            route is not None
            or leg.encrypted is not True
            or leg.stack != "python-ssl"
            or leg.host is None
            or leg.port is None
        ):
            self._put_source(
                name,
                target,
                key,
                _Source(observation=_unobservable(route), context=context),
            )
            self._refold(name, target)
            return False

        if context is None:
            # The pool admits before the tenant's client exists: that client's own admission
            # brings the context and settles the source, and the pool confirms it after. What
            # the leg says of the context it takes is the client's to show.
            if pool is not None and held is None:
                self._put_source(name, target, key, _Source(observation=_unsettled()))
                self._refold(name, target)
                return True

            self._put_source(name, target, key, _Source(observation=_not_enforced()))
            self._refold(name, target)
            return False

        offered = held_groups(context)

        # Not held to the leg's own list: another requirement's, or none.
        if offered is None or not set(offered) <= set(groups):
            self._put_source(
                name,
                target,
                key,
                _Source(observation=_not_enforced(), context=context),
            )
            self._refold(name, target)
            return False

        source = _Source(
            observation=None if held is None else held.observation,
            build=lambda: context,
            context=context,
            host=leg.host,
            port=leg.port,
            probing=True,
            enforced=True,
        )
        self._put_source(name, target, key, source)

        return source, context

    # ....................... #

    def observe(
        self,
        target: str,
        owner: Hashable,
        origin: Origin,
        tls: ssl.SSLObject | ssl.SSLSocket,
        *,
        at: datetime | None = None,
    ) -> None:
        """Record what a connection the driver just opened negotiated, as its own source.

        One owner's connections to one origin keep one observation per outcome, so a later
        handshake never hides a weaker one observed within the evidence TTL; those it outlived
        are dropped.

        :param target: The leg's target.
        :param owner: The client that opened it, kept in memory only.
        :param origin: The connection's host and port.
        :param tls: The connection, after its handshake.
        :param at: When the driver first showed it; now by default. A connection reported to a
            second target keeps the time it was first seen, so its evidence is not renewed.
        """

        with self._lock:
            entry = self._targets.get(target)

            if entry is None:
                return

            # Held to the target's own groups only: a connection on a strict leg's context.
            offered = held_groups(getattr(tls, "context", None))
            observation = handshake_observation(
                tls,
                at=utcnow() if at is None else at,
                enforced=offered is not None
                and set(offered) <= set(self._groups(target, entry.scope)),
            )

            if not self._room(target, entry, origin):
                self._refold(target, entry)
                return

            source: _SourceKey = (owner, "connection", origin)
            ttl = self.policy.evidence_ttl

            for key, held in list(entry.sources.items()):
                seen = held.observation

                if (
                    key[:3] == source
                    and seen is not None
                    and seen.observed_at + ttl <= observation.observed_at
                ):
                    self._pop_source(target, entry, key)

            outcome = (observation.verification, observation.negotiated, observation.limitations)
            key = (*source, outcome)
            kept = entry.sources.get(key)

            # A connection reported late keeps its first time, so it never replaces a later one.
            if (
                kept is None
                or kept.observation is None
                or kept.observation.observed_at < observation.observed_at
            ):
                self._put_source(target, entry, key, _Source(observation=observation))

            self._refold(target, entry)

    # ....................... #

    def forget(self, owner: Hashable) -> None:
        """Drop every source *owner* holds: a tenant's client the pool evicted, a direct
        client that closed or failed to construct, or the ownerless sources of an
        :meth:`admitted` call given neither *tenant* nor *owner*. A target no source is left
        on is dropped from the ledger."""

        with self._lock:
            for name, target in list(self._targets.items()):
                keys = [key for key in target.sources if key[0] == owner]

                if not keys:
                    continue

                for key in keys:
                    self._pop_source(name, target, key)

                if target.sources:
                    self._refold(name, target)

                else:
                    self._drop_target(name, target)
                    self._invalidate_record(name)

    def forget_admitted(self, owner: Hashable) -> None:
        """Drop every admitted leg source *owner* holds, keeping the sources its connections
        observed to age out with the evidence TTL. A target no source is left on is dropped
        from the ledger. On a tenant-routed target the owner's connection observations go with
        it: nothing the tenant's client showed outlives the pool releasing it."""

        with self._lock:
            for name, target in list(self._targets.items()):
                if target.routed:
                    keys = [key for key in target.sources if key[0] == owner]
                    retained: list[_SourceKey] = []

                else:
                    keys = [key for key in target.sources if key[0] == owner and key[1] == "leg"]
                    retained = [
                        key
                        for key, source in target.sources.items()
                        if key[0] == owner and key[1] == "connection" and not source.retained
                    ]

                if not keys and not retained:
                    continue

                for key in keys:
                    self._pop_source(name, target, key)

                for key in retained:
                    self._put_source(
                        name, target, key, attrs.evolve(target.sources[key], retained=True)
                    )

                if target.sources:
                    self._refold(name, target)

                else:
                    self._drop_target(name, target)
                    self._invalidate_record(name)

    @contextmanager
    def transaction(self) -> Iterator[None]:
        """Undo this thread's evidence changes when the block raises, keeping others'."""

        with self._lock:
            txn = _Transaction(start_epochs=dict(self._ledger_epochs))
            self._txn_stack().append(txn)

        try:
            yield

        except BaseException:
            with self._lock:
                self._txn_stack().pop()
                self._rollback(txn)

            raise

        else:
            with self._lock:
                self._txn_stack().pop()
                self._commit(txn)

    # ....................... #
    # Transaction state

    def _txn_stack(self) -> list[_Transaction]:
        stack: list[_Transaction] | None = getattr(self._txn_local, "stack", None)

        if stack is None:
            stack = []
            self._txn_local.stack = stack

        return stack

    def _image(self, target: _Target) -> _TargetImage:
        return _TargetImage(
            existed=True,
            generation=target.generation,
            scope=target.scope,
            implementation=target.implementation,
            routed=target.routed,
            overflow=target.overflow,
            lapses_at=target.lapses_at,
        )

    @staticmethod
    def _matches(live: _Target | None, written: _TargetImage) -> bool:
        return (
            live is not None
            and live.generation is written.generation
            and live.scope == written.scope
            and live.implementation == written.implementation
            and live.routed == written.routed
        )

    def _journal_target(
        self,
        name: str,
        old: _TargetImage,
        written: _TargetImage,
        generation: object | None,
    ) -> None:
        for txn in self._txn_stack():
            if not old.existed and generation is not None:
                txn.owned_generations.add(generation)

            entry = txn.targets.get(name)

            if entry is None:
                txn.targets[name] = _TargetWrite(old=old, written=written, generation=generation)

            else:
                if entry.generation is not generation and generation not in txn.owned_generations:
                    entry.old = old
                entry.written = written
                entry.generation = generation

    def _journal_field(
        self,
        name: str,
        target: _Target,
        field: str,
        old: object,
        written: object,
    ) -> None:
        generation = target.generation

        for txn in self._txn_stack():
            key = (name, field)
            entry = txn.fields.get(key)

            if entry is None:
                txn.fields[key] = _FieldWrite(
                    old=old,
                    written=written,
                    generation=generation,
                )

            else:
                if entry.generation is not generation and generation not in txn.owned_generations:
                    entry.old = old
                entry.written = written
                entry.generation = generation

            target_entry = txn.targets.get(name)

            if target_entry is not None and target_entry.written.existed:
                setattr(target_entry.written, field, written)

    def _set_overflow(self, name: str, target: _Target, value: bool) -> None:
        old = target.overflow
        target.overflow = value
        self._journal_field(name, target, "overflow", old, value)

    def _set_lapses_at(self, name: str, target: _Target, value: datetime | None) -> None:
        old = target.lapses_at
        target.lapses_at = value
        self._journal_field(name, target, "lapses_at", old, value)

    def _put_source(self, name: str, target: _Target, key: _SourceKey, source: _Source) -> None:
        stack = self._txn_stack()

        if stack:
            old_live = target.sources.get(key, _MISSING)

            for txn in stack:
                jkey = (name, key)
                entry = txn.sources.get(jkey)

                if entry is None:
                    txn.sources[jkey] = _SourceWrite(
                        old=old_live,
                        old_generation=target.generation,
                        written=source,
                        generation=target.generation,
                    )

                else:
                    if (
                        entry.generation is not target.generation
                        and target.generation not in txn.owned_generations
                    ):
                        entry.old = old_live
                        entry.old_generation = target.generation
                    entry.written = source
                    entry.generation = target.generation

        target.sources[key] = source

    def _pop_source(self, name: str, target: _Target, key: _SourceKey) -> None:
        stack = self._txn_stack()

        if stack:
            old_live = target.sources.get(key, _MISSING)

            for txn in stack:
                jkey = (name, key)
                entry = txn.sources.get(jkey)

                if entry is None:
                    txn.sources[jkey] = _SourceWrite(
                        old=old_live,
                        old_generation=target.generation,
                        written=_MISSING,
                        generation=target.generation,
                    )

                else:
                    if (
                        entry.generation is not target.generation
                        and target.generation not in txn.owned_generations
                    ):
                        entry.old = old_live
                        entry.old_generation = target.generation
                    entry.written = _MISSING
                    entry.generation = target.generation

        del target.sources[key]

    def _drop_target(self, name: str, target: _Target) -> None:
        old = self._image(target)
        del self._targets[name]
        self._journal_target(name, old, _TargetImage(), target.generation)

    def _propagate_target(
        self,
        name: str,
        image: _TargetImage,
        target: _Target | None,
    ) -> None:
        for enclosing in self._txn_stack():
            entry = enclosing.targets.get(name)

            if entry is not None:
                entry.written = image
                entry.generation = image.generation if image.existed else None

                # The inner transaction's _invalidate_record may have written
                # dirty[name] = False into every enclosing transaction; undo that when a
                # restored target comes back, so the enclosing commit refolds its record.
                if image.existed:
                    enclosing.dirty[name] = True

            for field in ("overflow", "lapses_at"):
                fentry = enclosing.fields.get((name, field))

                if fentry is None:
                    continue

                if image.existed and target is not None:
                    fentry.written = getattr(target, field)
                    fentry.generation = target.generation

                else:
                    fentry.written = _MISSING
                    fentry.generation = None

    def _propagate_field(
        self,
        name: str,
        field: str,
        target: _Target,
        value: object,
    ) -> None:
        for enclosing in self._txn_stack():
            fentry = enclosing.fields[(name, field)]
            fentry.written = value
            fentry.generation = target.generation
            target_entry = enclosing.targets.get(name)

            if target_entry is not None and target_entry.written.existed:
                setattr(target_entry.written, field, value)

    def _propagate_source(
        self,
        name: str,
        key: _SourceKey,
        restored: object,
        target: _Target,
    ) -> None:
        for enclosing in self._txn_stack():
            entry = enclosing.sources[(name, key)]
            entry.written = restored
            entry.generation = target.generation

            # The inner transaction's _invalidate_record also wrote
            # dirty[name] = False into every enclosing transaction; undo that
            # when the source it dropped comes back, or the enclosing commit
            # would invalidate a target whose record was restored.
            if restored is not _MISSING:
                enclosing.dirty[name] = True

    def _rollback(self, txn: _Transaction) -> None:
        pending_drops: list[str] = []

        for name, entry in txn.targets.items():
            live = self._targets.get(name)

            if entry.written.existed:
                if not self._matches(live, entry.written):
                    continue

                live = cast(_Target, live)

                if not entry.old.existed:
                    pending_drops.append(name)
                    continue

                live.generation = entry.old.generation
                live.scope = entry.old.scope
                live.implementation = entry.old.implementation
                live.routed = entry.old.routed

                if live.overflow == entry.written.overflow:
                    live.overflow = entry.old.overflow

                if live.lapses_at == entry.written.lapses_at:
                    live.lapses_at = entry.old.lapses_at

                self._propagate_target(name, self._image(live), live)

            elif live is None and entry.old.existed:
                live = _Target(
                    scope=entry.old.scope,
                    implementation=entry.old.implementation,
                    routed=entry.old.routed,
                    generation=entry.old.generation,
                    overflow=entry.old.overflow,
                    lapses_at=entry.old.lapses_at,
                )
                self._targets[name] = live
                self._propagate_target(name, self._image(live), live)

        for (name, field), field_entry in txn.fields.items():
            target = self._targets.get(name)

            if target is None or target.generation is not field_entry.generation:
                continue

            if getattr(target, field) != field_entry.written:
                continue

            setattr(target, field, field_entry.old)
            self._propagate_field(name, field, target, field_entry.old)

        for (name, key), source_entry in txn.sources.items():
            target = self._targets.get(name)

            if target is None:
                continue

            current = target.sources.get(key, _MISSING)
            unchanged = (current is _MISSING and source_entry.written is _MISSING) or (
                current is not _MISSING and current is source_entry.written
            )

            if not unchanged:
                continue

            if target.generation is source_entry.old_generation:
                if source_entry.old is _MISSING:
                    target.sources.pop(key, None)

                else:
                    target.sources[key] = cast(_Source, source_entry.old)

            elif source_entry.written is not _MISSING:
                target.sources.pop(key, None)

            else:
                continue

            restored = target.sources.get(key, _MISSING)
            self._propagate_source(name, key, restored, target)

        touched = (
            set(txn.targets) | {name for name, _ in txn.fields} | {name for name, _ in txn.sources}
        )

        for name in pending_drops:
            target = self._targets.get(name)

            if target is not None and target.sources:
                self._propagate_target(name, self._image(target), target)

        for name in touched:
            target = self._targets.get(name)

            if target is None or target.sources:
                continue

            del self._targets[name]
            self._propagate_target(name, _TargetImage(), None)

        for log_entry in txn.logged:
            self._logged.discard(log_entry)

        if self._txn_stack():
            return

        for name in touched | set(txn.dirty):
            if self._ledger_epochs.get(name, 0) != txn.start_epochs.get(name, 0):
                target = self._targets.get(name)

                if target is None:
                    self._ledger_invalidate(name)

                else:
                    self._refold(name, target)

    def _commit(self, txn: _Transaction) -> None:
        if self._txn_stack():
            return

        for name, record in txn.dirty.items():
            if not record:
                target = self._targets.get(name)

                if target is not None and self._ledger_epochs.get(name, 0) != txn.start_epochs.get(
                    name, 0
                ):
                    self._refold(name, target)

                else:
                    self._ledger_invalidate(name)

                continue

            target = self._targets.get(name)

            if target is None:
                self._ledger_invalidate(name)

            else:
                self._refold(name, target)

    # ....................... #

    def reprobe_due(self) -> timedelta | None:
        """Renew each deployment leg observed more than half the evidence TTL ago: a probed one
        by probing it again, any other by recording it again. A tenant's leg is not renewed.

        A record that lapsed while its target still holds sources is folded again, so a source
        that expired reads as not verified instead of its target vanishing.

        :returns: How long until the next record lapses, or ``None`` while none is held.
        """

        now = utcnow()
        half = self.policy.evidence_ttl / 2

        with self._lock:
            for name, target in list(self._targets.items()):
                renewed = False

                for key, source in list(target.sources.items()):
                    observation = source.observation

                    if (
                        target.routed
                        or key[1] != "leg"
                        or observation is None
                        or now - observation.observed_at < half
                    ):
                        continue

                    if source.build is None:
                        source.observation = attrs.evolve(observation, observed_at=now)
                        renewed = True

                    elif not source.probing:
                        self._probe(name, key, source)

                if renewed or (target.lapses_at is not None and target.lapses_at <= now):
                    self._refold(name, target)

            lapses = [target.lapses_at for target in self._targets.values() if target.lapses_at]

        return min(lapses) - now if lapses else None

    # ....................... #

    def when_idle(self, callback: Callable[[], None]) -> None:
        """Call *callback* once no probe is in flight: now, or from the thread of the last probe
        to end, each within :attr:`probe_timeout`."""

        with self._lock:
            if self._threads:
                self._idle.append(callback)
                return

        callback()

    # ....................... #

    def _groups(self, target: str, scope: CryptoScope) -> tuple[str, ...]:
        """The hybrid groups every transport requirement naming suites for *target* permits."""

        allowed: set[str] | None = None

        for requirement in self.policy.requirements:
            if requirement.permitted_suites is None or not _selects(requirement, target, scope):
                continue

            named = {str(suite) for suite in requirement.permitted_suites}
            allowed = named if allowed is None else allowed & named

        groups = tuple(suite for suite in HYBRID_GROUPS if allowed is not None and suite in allowed)

        return groups or DEFAULT_PROBE_GROUPS

    def _room(self, name: str, target: _Target, origin: Origin) -> bool:
        """Whether *origin* may join *target*'s sources, marking the target when it may not."""

        self._settle_overflow(name, target)

        if target.overflow:
            return any(key[2] == origin for key in target.sources)

        if len({key[2] for key in target.sources} | {origin}) > MAX_ORIGINS:
            self._set_overflow(name, target, True)
            return False

        return True

    def _settle_overflow(self, name: str, target: _Target) -> None:
        """Clear an overflow latch once retired sources leave room under the cap."""

        if target.overflow and len({key[2] for key in target.sources}) < MAX_ORIGINS:
            self._set_overflow(name, target, False)

    def _probe(self, target: str, key: _SourceKey, source: _Source) -> None:
        """Probe *source* in a thread of its own, which no event loop or caller waits for."""

        if source.build is None:
            return

        if source.context is None:
            try:
                source.context = source.build()

            # A CA file that cannot be read settles nothing until renewal builds it again; the
            # leg's own client reports it.
            except (OSError, ssl.SSLError, CoreException):
                self._unsettle(target, source)
                return

        source.probing = True
        thread = threading.Thread(
            target=contextvars.copy_context().run,
            args=(self._run_probe, target, key, source, source.context),
            name=f"transport-probe:{target}",
            daemon=True,
        )
        self._threads.add(thread)

        try:
            thread.start()

        # A runtime out of threads settles nothing until renewal starts one again; the leg's
        # client, and its admission, go on.
        except RuntimeError:
            self._threads.discard(thread)
            source.probing = False
            self._unsettle(target, source)

    def _unsettle(self, name: str, source: _Source) -> None:
        source.observation = _unsettled()

        if (target := self._targets.get(name)) is not None:
            self._refold(name, target)

    def _run_probe(
        self, target: str, key: _SourceKey, source: _Source, context: ssl.SSLContext
    ) -> None:
        observation: KexObservation | None = None
        idle: list[Callable[[], None]] = []

        try:
            observation = probe_handshake(
                source.host, source.port, context, self.probe_timeout, enforced=source.enforced
            )

        finally:
            with self._lock:
                self._threads.discard(threading.current_thread())
                source.probing = False
                entry = self._targets.get(target)

                # Not if its source was forgotten while it ran.
                if (
                    observation is not None
                    and entry is not None
                    and entry.sources.get(key) is source
                ):
                    source.observation = observation

                    if source.enforced:
                        passed = self._passes(target, entry, observation)
                        source.passed_at = observation.observed_at if passed else None

                    self._refold(target, entry)

                if not self._threads:
                    idle, self._idle = self._idle, []

            for callback in idle:
                callback()

    # ....................... #

    def _passes(self, name: str, target: _Target, observation: KexObservation) -> bool:
        """Whether *observation* alone meets every requirement that selects *name*."""

        now = utcnow()
        record = self._record(
            name, target, [observation], now, observation.observed_at + self.policy.evidence_ttl
        )
        findings = [
            finding
            for finding in assess(self.policy, (record,), now=now).findings
            if finding.component == name
        ]

        return bool(findings) and all(finding.status == "pass" for finding in findings)

    def _refold(self, name: str, target: _Target) -> None:
        """Fold every source's latest observation into *name*'s record, and record it."""

        now = utcnow()
        ttl = self.policy.evidence_ttl
        views: list[KexObservation] = []
        expiries: list[datetime] = []

        for key, source in list(target.sources.items()):
            observation = source.observation

            if observation is None:
                continue

            if observation.observed_at + ttl > now:
                expiries.append(observation.observed_at + ttl)

            elif source.retained:
                self._pop_source(name, target, key)
                continue

            else:
                # Stays in the fold until its source observes again or goes away.
                observation = attrs.evolve(
                    observation,
                    verification="not_run",
                    negotiated=None,
                    limitations=frozenset({"not_verified"}),
                )

            views.append(observation)

        if not target.sources:
            self._drop_target(name, target)
            self._invalidate_record(name)
            return

        self._settle_overflow(name, target)

        # Every source left is still being probed: nothing is settled, and the result of a
        # source that went away must not stand in the meantime.
        if not views:
            views.append(_unsettled())

        # The record holds until its first live source expires, and is folded again then.
        lapses_at = min(expiries, default=now + ttl)
        self._set_lapses_at(name, target, lapses_at)
        evidence = self._record(name, target, views, now, lapses_at)
        self._record_evidence(evidence)
        self._log(evidence, now)

    def _record_evidence(self, evidence: CryptoEvidence) -> None:
        stack = self._txn_stack()

        if stack:
            for txn in stack:
                txn.dirty[evidence.component] = True

        else:
            self._ledger_record(evidence)

    def _invalidate_record(self, name: str) -> None:
        stack = self._txn_stack()

        if stack:
            for txn in stack:
                txn.dirty[name] = False

        else:
            self._ledger_invalidate(name)

    def _ledger_record(self, evidence: CryptoEvidence) -> None:
        self.ledger.record(evidence)
        name = evidence.component
        self._ledger_epochs[name] = self._ledger_epochs.get(name, 0) + 1

    def _ledger_invalidate(self, name: str) -> None:
        self.ledger.invalidate(name)
        self._ledger_epochs[name] = self._ledger_epochs.get(name, 0) + 1

    def _record(
        self,
        name: str,
        target: _Target,
        views: list[KexObservation],
        now: datetime,
        expires_at: datetime,
    ) -> CryptoEvidence:
        """*name*'s record folded from *views*, the least favourable fact winning."""

        outcomes = {view.verification for view in views}
        limitations: set[Limitation] = set().union(*(view.limitations for view in views))

        if target.overflow:
            limitations.add("not_verified")

        failed = sum(view.verification == "failed" for view in views)
        limited = sum(view.verification != "failed" and bool(view.limitations) for view in views)
        parameters: dict[str, int | str] = {
            "sources_failed": failed,
            "sources_limited": limited,
            "sources_clean": len(views) - failed - limited,
        }

        if routes := sorted({view.route for view in views if view.route}):
            parameters["route"] = routes[0]

        python_ssl = target.implementation == "python-ssl"

        if python_ssl and opportunistic():
            parameters["runtime"] = "opportunistic"

        return CryptoEvidence(
            component=name,
            purpose=CryptoPurpose.TRANSPORT,
            scope=target.scope,
            implementation=target.implementation,
            provider_version=runtime_version() if python_ssl else None,
            level=(
                EvidenceLevel.NEGOTIATED
                if all(view.handshake for view in views)
                else EvidenceLevel.CONFIGURED
            ),
            negotiated_suite=(
                SuiteId(views[0].negotiated) if len(views) == 1 and views[0].negotiated else None
            ),
            observed_suites=(
                Counter(SuiteId(view.negotiated) for view in views if view.negotiated)
                if len(views) > 1
                else {}
            ),
            verification=(
                "failed"
                if "failed" in outcomes
                else "not_run"
                if "not_run" in outcomes
                else "passed"
            ),
            observed_at=now,
            expires_at=expires_at,
            limitations=frozenset(limitations),
            parameters=parameters,
        )

    def _log(self, evidence: CryptoEvidence, now: datetime) -> None:
        """Log each finding on *evidence* that does not pass, once per target and outcome."""

        for finding in assess(self.policy, (evidence,), now=now).findings:
            if finding.component != evidence.component or finding.status in (
                "pass",
                "not_applicable",
            ):
                continue

            key = (evidence.component, finding.requirement, finding.status, finding.reason)

            if key in self._logged:
                continue

            for txn in self._txn_stack():
                txn.logged.add(key)

            self._logged.add(key)
            logger.warning(
                "transport.kex.finding",
                target=evidence.component,
                requirement=finding.requirement,
                status=finding.status,
                reason=finding.reason,
            )


# ....................... #


def _unsettled() -> KexObservation:
    return KexObservation(
        verification="not_run",
        limitations=frozenset({"not_verified"}),
        handshake=False,
        observed_at=utcnow(),
    )


def _unobservable(route: str | None) -> KexObservation:
    return KexObservation(
        verification="not_run",
        limitations=frozenset({"unobservable"}),
        handshake=False,
        route=route,
        observed_at=utcnow(),
    )


def _not_enforced() -> KexObservation:
    """A strict leg whose driver's handshakes do not run on a context held to its groups."""

    return KexObservation(
        verification="not_run",
        limitations=frozenset({"not_enforced"}),
        handshake=False,
        observed_at=utcnow(),
    )


def _selects(requirement: CryptoRequirement, target: str, scope: CryptoScope) -> bool:
    """Whether *requirement* is a transport requirement that judges *target*'s record."""

    return (
        requirement.purpose is CryptoPurpose.TRANSPORT
        and (requirement.scope is None or scope in (requirement.scope, CryptoScope.DEPLOYMENT))
        and target.startswith(requirement.component_prefix or "")
    )
