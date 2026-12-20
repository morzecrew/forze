"""Key-exchange evidence for every leg a guard admits, folded into one record per target.

Report mode: a leg's own handshakes are left as they are. A leg whose driver takes a context
forze builds is probed on a separate context held to hybrid groups, with no application bytes
written; any other leg is recorded as unobservable. Each target keeps one record in the crypto
evidence ledger, folded from every source that observed it, the least favourable fact winning.
"""

import contextvars
import functools
import socket
import ssl
import threading
from collections import Counter
from collections.abc import Callable, Hashable
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Final, final

import attrs

from forze.application._logger import logger
from forze.base.crypto import CryptoPurpose, SuiteId
from forze.base.exceptions import CoreException
from forze.base.primitives import monotonic, utcnow

# The submodule, not the package: the package reaches back here through tenancy.
from ..crypto.assurance import (
    CryptoEvidence,
    CryptoPolicy,
    CryptoScope,
    EvidenceLevel,
    Limitation,
    assess,
)
from .kex import (
    DEFAULT_PROBE_GROUPS,
    HYBRID_GROUPS,
    KexObservation,
    handshake_observation,
    kex_capable,
    opportunistic,
    runtime_version,
)
from .policy import TransportLeg, TransportPolicy

if TYPE_CHECKING:
    from ..crypto.ports import CryptoEvidenceLedgerPort

# ----------------------- #

PROBE_TIMEOUT: Final[float] = 5.0
"""Seconds a probe's TCP connect and handshake share, apart from the driver's own timeouts."""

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

# ....................... #


def probe_handshake(
    host: str, port: int, context: ssl.SSLContext, timeout: float
) -> KexObservation:
    """Open TCP to *host*:*port*, complete a TLS 1.3 handshake on *context*, and close. Nothing
    is written but the handshake: no request, no credential.

    :param context: The probe's own context. Its minimum version is set to TLS 1.3, which a
        context from ``client_context(groups=...)`` already holds.
    :returns: What the handshake showed; ``failed`` where the peer refused it, and
        ``not_run`` with ``not_verified`` where it timed out, could not connect, or did not
        verify.
    """

    # Key exchange is only measured on TLS 1.3; stated here, where the socket is wrapped.
    context.minimum_version = ssl.TLSVersion.TLSv1_3
    deadline = monotonic() + timeout

    try:
        with socket.create_connection((host, port), timeout=timeout) as raw:
            raw.settimeout(max(deadline - monotonic(), 0.001))

            with context.wrap_socket(raw, server_hostname=host) as tls:
                return handshake_observation(tls, at=utcnow())

    except ssl.SSLCertVerificationError:
        pass

    except ssl.SSLError as error:
        if error.reason in _REFUSED:
            return KexObservation(verification="failed", observed_at=utcnow())

    except OSError:
        pass

    return _unsettled()


# ....................... #


@attrs.define(slots=True, kw_only=True, eq=False)
class _Source:
    observation: KexObservation | None = None
    build: Callable[[], ssl.SSLContext] | None = None
    """Builds the probe's context, for a source a probe renews."""
    context: ssl.SSLContext | None = None
    """The context it built, which each probe of the source reuses."""
    host: str = ""
    port: int = 0
    probing: bool = False


@attrs.define(slots=True, kw_only=True, eq=False)
class _Target:
    scope: CryptoScope
    implementation: str
    routed: bool
    sources: dict[_SourceKey, _Source] = attrs.field(factory=dict[_SourceKey, _Source])
    overflow: bool = False
    lapses_at: datetime | None = None
    """When its last record lapses, and renewal folds it again."""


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

    # ....................... #

    def admitted(
        self,
        leg: TransportLeg,
        transport: TransportPolicy,
        *,
        tenant: Hashable | None = None,
        owner: Hashable | None = None,
    ) -> None:
        """Record *leg*, admitted under *transport*: probe it in the background where its
        driver takes a context forze builds, else record it as unobservable. Once per source.

        :param tenant: For a tenant-routed pool, an opaque key for the tenant's client, kept in
            memory only; ``None`` for a deployment's own client.
        :param owner: For a direct client, an opaque key for the client that admitted the leg,
            kept in memory only and handed to :meth:`forget` when it closes or fails to
            construct; ``None`` keeps the source ownerless. Ignored when *tenant* is given.
        """

        declared = leg.channel != "tcp" and transport.local_leg(leg.target) is not None

        # A plaintext leg has no key exchange: the transport floor's findings cover it.
        if leg.encrypted is False and not declared:
            return

        origin: Origin = (leg.host or "", leg.port)
        key: _SourceKey = (tenant if tenant is not None else owner, "leg", origin)

        with self._lock:
            target = self._targets.get(leg.target)

            if target is None:
                target = self._targets[leg.target] = _Target(
                    scope=CryptoScope.DEPLOYMENT if tenant is None else CryptoScope.TENANT_STORAGE,
                    implementation=leg.stack,
                    routed=tenant is not None,
                )

            # A tenant's own client admits its leg again: the pool already recorded it.
            if key in target.sources or (tenant is None and target.routed):
                return

            if not self._room(target, origin):
                self._refold(leg.target, target)
                return

            route = "local_gateway" if declared else "proxied" if leg.proxied else None

            if (
                route is not None
                or not leg.accepts_context
                or leg.encrypted is not True
                or leg.stack != "python-ssl"
                or leg.host is None
                or leg.port is None
                or not kex_capable()
            ):
                target.sources[key] = _Source(observation=_unobservable(route))
                self._refold(leg.target, target)
                return

            build = functools.partial(
                transport.client_context,
                driver_default=leg.driver_default,
                groups=self._groups(leg.target, target.scope),
            )
            source = target.sources[key] = _Source(build=build, host=leg.host, port=leg.port)
            self._probe(leg.target, key, source)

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

        observation = handshake_observation(tls, at=utcnow() if at is None else at)

        with self._lock:
            entry = self._targets.get(target)

            if entry is None:
                return

            if not self._room(entry, origin):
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
                    del entry.sources[key]

            outcome = (observation.verification, observation.negotiated, observation.limitations)
            key = (*source, outcome)
            kept = entry.sources.get(key)

            # A connection reported late keeps its first time, so it never replaces a later one.
            if (
                kept is None
                or kept.observation is None
                or kept.observation.observed_at < observation.observed_at
            ):
                entry.sources[key] = _Source(observation=observation)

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
                    del target.sources[key]

                if target.sources:
                    self._refold(name, target)

                else:
                    del self._targets[name]
                    self.ledger.invalidate(name)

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
            for name, target in self._targets.items():
                renewed = False

                for key, source in target.sources.items():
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
            if (
                requirement.purpose is not CryptoPurpose.TRANSPORT
                or requirement.permitted_suites is None
                or (
                    requirement.scope is not None
                    and scope not in (requirement.scope, CryptoScope.DEPLOYMENT)
                )
                or not target.startswith(requirement.component_prefix or "")
            ):
                continue

            named = {str(suite) for suite in requirement.permitted_suites}
            allowed = named if allowed is None else allowed & named

        groups = tuple(suite for suite in HYBRID_GROUPS if allowed is not None and suite in allowed)

        return groups or DEFAULT_PROBE_GROUPS

    def _room(self, target: _Target, origin: Origin) -> bool:
        """Whether *origin* may join *target*'s sources, marking the target when it may not."""

        if target.overflow:
            return any(key[2] == origin for key in target.sources)

        if len({key[2] for key in target.sources} | {origin}) > MAX_ORIGINS:
            target.overflow = True
            return False

        return True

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
            observation = probe_handshake(source.host, source.port, context, self.probe_timeout)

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
                    self._refold(target, entry)

                if not self._threads:
                    idle, self._idle = self._idle, []

            for callback in idle:
                callback()

    # ....................... #

    def _refold(self, name: str, target: _Target) -> None:
        """Fold every source's latest observation into *name*'s record, and record it."""

        now = utcnow()
        ttl = self.policy.evidence_ttl
        views: list[KexObservation] = []
        expiries: list[datetime] = []

        for source in target.sources.values():
            observation = source.observation

            if observation is None:
                continue

            if observation.observed_at + ttl > now:
                expiries.append(observation.observed_at + ttl)

            else:
                # Stays in the fold until its source observes again or goes away.
                observation = attrs.evolve(
                    observation,
                    verification="not_run",
                    negotiated=None,
                    limitations=frozenset({"not_verified"}),
                )

            views.append(observation)

        # Every source left is still being probed: nothing is settled, and the result of a
        # source that went away must not stand in the meantime.
        if not views:
            views.append(_unsettled())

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

        # The record holds until its first live source expires, and is folded again then.
        target.lapses_at = min(expiries, default=now + ttl)
        python_ssl = target.implementation == "python-ssl"

        if python_ssl and opportunistic():
            parameters["runtime"] = "opportunistic"

        evidence = CryptoEvidence(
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
            expires_at=target.lapses_at,
            limitations=frozenset(limitations),
            parameters=parameters,
        )
        self.ledger.record(evidence)
        self._log(evidence, now)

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
