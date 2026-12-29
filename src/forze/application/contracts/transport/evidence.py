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
    placeholder: bool = False
    """Whether it intentionally holds no observation, as a strict alternative with no handshake."""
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
class _TargetFacts:
    """A target's existence facts at one generation."""

    generation: object
    scope: CryptoScope
    implementation: str
    routed: bool


@attrs.define(slots=True, eq=False)
class _JournalRecord:
    """One component write; its predecessor is the value the write masked."""

    prev: "_JournalRecord | None"
    value: object
    generation: object | None
    owners: tuple["_Transaction", ...]
    state: str
    kind: str
    derived: bool = False


@attrs.define(slots=True)
class _Journal:
    """Per-component write chains for one target."""

    facts: _JournalRecord | None = None
    fields: dict[str, _JournalRecord] = attrs.field(factory=dict[str, _JournalRecord])
    sources: dict[_SourceKey, _JournalRecord] = attrs.field(
        factory=dict[_SourceKey, _JournalRecord]
    )


@attrs.define(slots=True, eq=False)
class _Transaction:
    """What one thread's evidence changes touched, so a rollback undoes only those."""

    start_epochs: dict[str, int] = attrs.field(factory=dict[str, int])
    records: list[tuple[str, _JournalRecord]] = attrs.field(
        factory=list[tuple[str, _JournalRecord]]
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
    _journals: dict[str, _Journal] = attrs.field(factory=dict[str, _Journal], init=False)
    _threads: set[threading.Thread] = attrs.field(factory=set[threading.Thread], init=False)
    _logged: set[tuple[str, str, str, str]] = attrs.field(
        factory=set[tuple[str, str, str, str]], init=False
    )
    _idle: list[Callable[[], None]] = attrs.field(factory=list[Callable[[], None]], init=False)
    _ledger_epochs: dict[str, int] = attrs.field(factory=dict[str, int], init=False)
    _txn_local: threading.local = attrs.field(factory=threading.local, init=False)
    _deriving: bool = attrs.field(default=False, init=False)
    """Whether rollback is materializing state, so overflow keeps its derived latch."""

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
                self._append_target(leg.target, self._facts(target), target.generation)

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
                self._probe_missing(leg.target, key, target.sources[key], target)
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
                    probe.placeholder = True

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
            # A journal without a live target resolves no source: a target is materialized
            # whenever any of its generations resolves one, so dead journals never enter here.
            for name in list(self._targets):
                journal = self._journals[name]

                before_facts, before_retained = self._live_view(name)
                writes = [
                    (key, facts.generation)
                    for facts, sources in self._resolved_generations(journal)
                    for key in sources
                    if key[0] == owner
                ]

                if writes:
                    for key, generation in writes:
                        self._append_source(name, key, _MISSING, generation)

                    self._resync_live(name, before_facts, before_retained)

    def forget_admitted(self, owner: Hashable) -> None:
        """Drop every admitted leg source *owner* holds, keeping the sources its connections
        observed to age out with the evidence TTL. A target no source is left on is dropped
        from the ledger. On a tenant-routed target the owner's connection observations go with
        it: nothing the tenant's client showed outlives the pool releasing it."""

        with self._lock:
            # A journal without a live target resolves no source: a target is materialized
            # whenever any of its generations resolves one, so dead journals never enter here.
            for name in list(self._targets):
                journal = self._journals[name]

                before_facts, before_retained = self._live_view(name)
                writes: list[tuple[_SourceKey, object, object]] = []

                for facts, sources in self._resolved_generations(journal):
                    for key, source in sources.items():
                        if key[0] != owner:
                            continue

                        if facts.routed or key[1] == "leg":
                            writes.append((key, facts.generation, _MISSING))

                        elif key[1] == "connection" and not source.retained:
                            writes.append(
                                (key, facts.generation, attrs.evolve(source, retained=True))
                            )

                if writes:
                    for key, generation, value in writes:
                        self._append_source(name, key, value, generation)

                    self._resync_live(name, before_facts, before_retained)

    def _discard_dead_journal(self, name: str, journal: _Journal) -> None:
        """Drop *name*'s journal where no active transaction can restore a record."""

        chains: list[_JournalRecord | None] = [
            journal.facts,
            *journal.fields.values(),
            *journal.sources.values(),
        ]

        for tail in chains:
            record = tail

            while record is not None:
                # An active record is what a rollback can restore; its chain is kept.
                if record.state != "committed" or record.owners:
                    return

                record = record.prev

        del self._journals[name]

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

    def _journal(self, name: str) -> _Journal:
        journal = self._journals.get(name)

        if journal is None:
            journal = _Journal()
            self._journals[name] = journal

        return journal

    def _facts(self, target: _Target) -> _TargetFacts:
        return _TargetFacts(
            generation=target.generation,
            scope=target.scope,
            implementation=target.implementation,
            routed=target.routed,
        )

    def _append(
        self,
        name: str,
        prev: _JournalRecord | None,
        value: object,
        generation: object | None,
        kind: str,
        *,
        derived: bool = False,
    ) -> _JournalRecord:
        stack = self._txn_stack()
        record = _JournalRecord(
            prev=prev,
            value=value,
            generation=generation,
            owners=tuple(stack),
            state="active" if stack else "committed",
            kind=kind,
            derived=derived,
        )

        for txn in stack:
            txn.records.append((name, record))

        return record

    def _append_target(
        self,
        name: str,
        value: object,
        generation: object | None,
    ) -> None:
        journal = self._journal(name)
        record = self._append(name, journal.facts, value, generation, "target")
        journal.facts = record

        if record.state == "committed":
            self._collapse_facts(name)

    def _append_field(self, name: str, field: str, value: object, generation: object) -> None:
        journal = self._journal(name)
        record = self._append(
            name, journal.fields.get(field), value, generation, "field", derived=True
        )
        journal.fields[field] = record

        if record.state == "committed":
            self._collapse_facts(name)
            self._collapse_field(name, field)

    def _append_source(
        self,
        name: str,
        key: _SourceKey,
        value: object,
        generation: object,
        *,
        derived: bool = False,
    ) -> None:
        journal = self._journal(name)
        record = self._append(
            name, journal.sources.get(key), value, generation, "source", derived=derived
        )
        journal.sources[key] = record

        if record.state == "committed":
            if not derived:
                self._promote_generation(name, generation)

            self._collapse_facts(name)
            self._collapse_source(name, key)

    def _promote_generation(self, name: str, generation: object) -> None:
        journal = self._journals.get(name)
        record = None if journal is None else journal.facts

        while record is not None:
            if record.generation is generation and record.value is not _MISSING:
                if record.state != "committed":
                    record.state = "committed"
                    record.owners = ()
                return

            record = record.prev

    @staticmethod
    def _potential_live_generations(journal: _Journal) -> frozenset[object]:
        needed: set[object] = set()

        for chain in journal.sources.values():
            record: _JournalRecord | None = chain

            while record is not None:
                if record.state == "aborted":
                    record = record.prev
                    continue

                if record.state == "active":
                    if record.value is not _MISSING and record.generation is not None:
                        needed.add(record.generation)
                    record = record.prev
                    continue

                if record.value is not _MISSING and record.generation is not None:
                    needed.add(record.generation)
                break

        return frozenset(needed)

    def _resolve_target(self, name: str) -> _TargetFacts | None:
        journal = self._journals.get(name)

        if journal is None:
            return None

        record = journal.facts

        while record is not None:
            if record.value is not _MISSING:
                facts = cast(_TargetFacts, record.value)

                if self._resolve_sources(journal, facts.generation):
                    return facts

            record = record.prev

        return None

    @staticmethod
    def _resolve_field(
        journal: _Journal | None,
        field: str,
        generation: object,
        default: object,
    ) -> object:
        record = None if journal is None else journal.fields.get(field)

        while record is not None:
            if record.state == "aborted":
                record = record.prev
                continue

            if record.generation is generation:
                return default if record.value is _MISSING else record.value

            record = record.prev

        return default

    @staticmethod
    def _resolve_sources(journal: _Journal, generation: object) -> dict[_SourceKey, _Source]:
        sources: dict[_SourceKey, _Source] = {}

        for key, record in journal.sources.items():
            current: _JournalRecord | None = record

            while current is not None:
                if current.state == "aborted":
                    current = current.prev
                    continue

                if current.generation is not generation or current.value is _MISSING:
                    break

                sources[key] = cast(_Source, current.value)
                break

        return sources

    def _resolved_generations(
        self, journal: _Journal
    ) -> list[tuple[_TargetFacts, dict[_SourceKey, _Source]]]:
        generations: list[tuple[_TargetFacts, dict[_SourceKey, _Source]]] = []
        record = journal.facts

        while record is not None:
            facts = cast(_TargetFacts, record.value)
            generations.append((facts, self._resolve_sources(journal, facts.generation)))
            record = record.prev

        return generations

    def _live_view(self, name: str) -> tuple[_TargetFacts | None, dict[_SourceKey, bool]]:
        facts = self._resolve_target(name)
        journal = self._journals.get(name)

        if facts is None or journal is None:
            return facts, {}

        return facts, {
            key: source.retained
            for key, source in self._resolve_sources(journal, facts.generation).items()
        }

    def _resync_live(
        self,
        name: str,
        before_facts: _TargetFacts | None,
        before_retained: dict[_SourceKey, bool],
    ) -> None:
        facts, retained = self._live_view(name)

        if facts is before_facts and retained == before_retained:
            return

        self._materialize(name)
        target = self._targets.get(name)

        if target is None:
            self._invalidate_record(name)

        else:
            self._refold(name, target)

    def _materialize(self, name: str) -> None:
        facts = self._resolve_target(name)
        journal = self._journals.get(name)

        if facts is None or journal is None:
            self._targets.pop(name, None)
            return

        sources = self._resolve_sources(journal, facts.generation)

        if not sources:
            self._targets.pop(name, None)
            return

        target = self._targets.get(name)

        if target is None:
            target = _Target(
                scope=facts.scope,
                implementation=facts.implementation,
                routed=facts.routed,
                generation=facts.generation,
            )
            self._targets[name] = target

        else:
            target.scope = facts.scope
            target.implementation = facts.implementation
            target.routed = facts.routed
            target.generation = facts.generation

        target.sources.clear()
        target.sources.update(sources)
        target.overflow = cast(
            bool,
            self._resolve_field(journal, "overflow", facts.generation, False),
        )
        target.lapses_at = cast(
            datetime | None,
            self._resolve_field(journal, "lapses_at", facts.generation, None),
        )

        for key, source in list(target.sources.items()):
            self._probe_missing(name, key, source, target)

    @staticmethod
    def _records(tail: _JournalRecord | None) -> list[_JournalRecord]:
        records: list[_JournalRecord] = []

        while tail is not None:
            records.append(tail)
            tail = tail.prev

        return records

    @staticmethod
    def _collapse_chain(
        records: list[_JournalRecord],
        needed: frozenset[object] = frozenset(),
    ) -> _JournalRecord | None:
        """Keep the live record and what active txns or retained facts still need."""

        if not records:
            return None

        anchor = next(
            (
                index
                for index, record in enumerate(records)
                if record.state == "committed" and not record.owners
            ),
            None,
        )

        if anchor is None:
            kept = records
            extras: list[_JournalRecord] = []

        else:
            kept = records[: anchor + 1]
            kind = records[0].kind

            def represents(record: _JournalRecord) -> bool:
                if kind == "target":
                    return record.value is not _MISSING

                return record.state == "committed" and not record.owners

            present = {
                record.generation
                for record in kept
                if record.generation in needed and represents(record)
            }
            hidden: dict[object, _JournalRecord] = {}

            # A source chain stops at its newest settled record, so older source records
            # never resolve.  A field or target chain resolves the newest record for the
            # generation, so keep the first (newest) eligible record per needed generation.
            if kind != "source":
                for record in records[anchor + 1 :]:
                    if (
                        record.generation in needed
                        and record.generation not in present
                        and record.generation not in hidden
                        and represents(record)
                    ):
                        hidden[record.generation] = record

            hidden_ids = {id(record) for record in hidden.values()}
            extras = [
                record
                for record in records[anchor + 1 :]
                if record.state == "active" or bool(record.owners) or id(record) in hidden_ids
            ]

        previous: _JournalRecord | None = None

        for record in reversed(kept):
            record.prev = previous
            previous = record

        if extras:
            previous = None

            for record in reversed(extras):
                record.prev = previous
                previous = record

            kept[-1].prev = previous

        return kept[0]

    @staticmethod
    def _needed_generations(journal: _Journal) -> frozenset[object]:
        return TransportEvidence._potential_live_generations(journal)

    def _collapse_facts(self, name: str) -> None:
        journal = self._journals[name]
        journal.facts = self._collapse_chain(
            self._records(journal.facts), needed=self._needed_generations(journal)
        )

    def _collapse_field(self, name: str, field: str) -> None:
        journal = self._journals[name]
        journal.fields[field] = cast(
            _JournalRecord,
            self._collapse_chain(
                self._records(journal.fields[field]), needed=self._needed_generations(journal)
            ),
        )

    def _collapse_source(self, name: str, key: _SourceKey) -> None:
        journal = self._journals[name]
        journal.sources[key] = cast(
            _JournalRecord,
            self._collapse_chain(
                self._records(journal.sources[key]), needed=self._needed_generations(journal)
            ),
        )

    def _prune(self, names: set[str]) -> None:
        for name in names:
            journal = self._journals.get(name)

            if journal is None:
                continue

            needed = self._needed_generations(journal)
            facts: list[_JournalRecord] = []

            for record in self._records(journal.facts):
                if record.state != "aborted" or (
                    record.value is not _MISSING
                    and record.generation is not None
                    and record.generation in needed
                ):
                    facts.append(record)

            journal.facts = self._collapse_chain(facts, needed=needed)

            for field, tail in list(journal.fields.items()):
                kept = [record for record in self._records(tail) if record.state != "aborted"]
                collapsed = self._collapse_chain(kept, needed=needed)

                if collapsed is None:
                    del journal.fields[field]
                else:
                    journal.fields[field] = collapsed

            for key, tail in list(journal.sources.items()):
                kept = [record for record in self._records(tail) if record.state != "aborted"]
                collapsed = self._collapse_chain(kept, needed=needed)

                if collapsed is None:
                    del journal.sources[key]
                else:
                    journal.sources[key] = collapsed

            if journal.facts is None and not journal.fields and not journal.sources:
                del self._journals[name]

    def _set_overflow(self, name: str, target: _Target, value: bool) -> None:
        target.overflow = value
        self._append_field(name, "overflow", value, target.generation)

    def _set_lapses_at(self, name: str, target: _Target, value: datetime | None) -> None:
        target.lapses_at = value
        self._append_field(name, "lapses_at", value, target.generation)

    def _put_source(self, name: str, target: _Target, key: _SourceKey, source: _Source) -> None:
        target.sources[key] = source
        self._append_source(name, key, source, target.generation)

    def _pop_source(
        self, name: str, target: _Target, key: _SourceKey, *, derived: bool = False
    ) -> None:
        del target.sources[key]
        self._append_source(name, key, _MISSING, target.generation, derived=derived)

    def _drop_target(self, name: str, target: _Target) -> None:
        del self._targets[name]

    def _drop_or_rematerialize(self, name: str, target: _Target) -> None:
        self._drop_target(name, target)
        self._materialize(name)
        restored = self._targets.get(name)

        if restored is None:
            self._invalidate_record(name)
            return

        self._refold(name, restored)

    def _rollback(self, txn: _Transaction) -> None:
        touched = {name for name, _ in txn.records}

        for _, record in txn.records:
            if record.state == "active" and any(owner is txn for owner in record.owners):
                record.state = "aborted"
                record.owners = ()

        for name in touched:
            self._materialize(name)

        self._prune(touched)

        for log_entry in txn.logged:
            self._logged.discard(log_entry)

        if self._txn_stack():
            for name in touched:
                if name in self._targets:
                    for enclosing in self._txn_stack():
                        enclosing.dirty[name] = True

            return

        for name in touched | set(txn.dirty):
            if self._ledger_epochs.get(name, 0) != txn.start_epochs.get(name, 0):
                target = self._targets.get(name)

                if target is None:
                    self._ledger_invalidate(name)

                else:
                    self._deriving = True

                    try:
                        self._refold(name, target)

                    finally:
                        self._deriving = False

        self._discard_dead_journals(touched | set(txn.dirty), txn.start_epochs)

    def _commit(self, txn: _Transaction) -> None:
        if self._txn_stack():
            for _, record in txn.records:
                if record.state == "active" and any(owner is txn for owner in record.owners):
                    record.owners = tuple(owner for owner in record.owners if owner is not txn)

            return

        promoted: list[tuple[str, object]] = []

        for name, record in txn.records:
            if record.state == "active" and any(owner is txn for owner in record.owners):
                record.state = "committed"
                record.owners = ()

                if record.kind == "source" and not record.derived and record.generation is not None:
                    promoted.append((name, record.generation))

        for name, generation in promoted:
            self._promote_generation(name, generation)

        self._prune({name for name, _ in txn.records})

        for name, flag in txn.dirty.items():
            if not flag:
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

        self._discard_dead_journals(
            {name for name, _ in txn.records} | set(txn.dirty), txn.start_epochs
        )

    def _discard_dead_journals(self, names: set[str], start_epochs: dict[str, int]) -> None:
        for name in names:
            if name in self._targets:
                continue

            journal = self._journals.get(name)

            if journal is None:
                continue

            self._discard_dead_journal(name, journal)

            if name not in self._journals and self._ledger_epochs.get(name, 0) == start_epochs.get(
                name, 0
            ):
                self._ledger_invalidate(name)

    # ....................... #

    def reprobe_due(self) -> timedelta | None:
        """Renew each deployment leg observed more than half the evidence TTL ago: a probed one
        by probing it again, any other by recording it again. A tenant's leg is not renewed.
        A restored probe-capable source that lacks an observation has its probe started, unless
        it is on a tenant-routed target or is a strict-alternative placeholder.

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
                    if key[1] != "leg":
                        continue

                    if target.routed:
                        continue

                    observation = source.observation

                    if observation is None:
                        self._probe_missing(name, key, source, target)
                        continue

                    if now - observation.observed_at < half:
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

        if (
            target.overflow
            and not self._deriving
            and len({key[2] for key in target.sources}) < MAX_ORIGINS
        ):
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

    def _probe_missing(self, name: str, key: _SourceKey, source: _Source, target: _Target) -> None:
        """Start a restored source's dropped probe; a tenant-routed target settles on its own
        client, and a strict-alternative placeholder holds no observation to renew."""

        if (
            source.observation is None
            and not source.placeholder
            and not target.routed
            and source.build is not None
            and not source.probing
        ):
            self._probe(name, key, source)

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
                self._pop_source(name, target, key, derived=True)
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
            self._drop_or_rematerialize(name, target)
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

        if name not in self._targets:
            journal = self._journals.get(name)

            if journal is not None:
                self._discard_dead_journal(name, journal)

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
