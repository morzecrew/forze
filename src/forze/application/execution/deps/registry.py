"""Authoring dependency registry (compose, freeze, resolve)."""

import inspect
import os
from collections.abc import Iterable, Iterator
from typing import TYPE_CHECKING, Any, Self, cast, final

import attrs

from forze.application._logger import logger as _logger

if TYPE_CHECKING:
    from opentelemetry.trace import Tracer

    from forze.base.logging import Logger

from forze.application.contracts.crypto import (
    CryptoAssessment,
    CryptoEvidence,
    CryptoEvidenceSource,
    CryptoPolicy,
    CryptoPolicyDepKey,
    CryptoPurpose,
    CryptoSecretUse,
    CryptoSecretUser,
    CryptoSuiteUser,
    assess,
)
from forze.application.contracts.deps import (
    DeclaresRequirements,
    Deps,
    DepsModule,
    ProviderStore,
)
from forze.application.contracts.inventory import FrozenSpecRegistry, SpecRegistry, SpecSource
from forze.base.crypto import REVIEW_REQUIRED, SUITE_CATALOGUE
from forze.base.exceptions import exc
from forze.base.primitives import (
    SeededEntropySource,
    SystemSecretEntropy,
    current_entropy_source,
    current_secret_entropy,
    utcnow,
)

from ..interception import PortInterceptor, PortInterceptorChain
from ..posture import (
    FrameworkSpecSource,
    LifecycleContributor,
    PostureAware,
    WiringFinding,
    synthetic_finding,
)
from ..tracing import RuntimeTracer, runtime_tracer_from_flag
from .frozen import FrozenDepsRegistry
from .resolution import (
    ResolutionTracer,
    resolution_tracer_from_flag,
)
from .shared_secrets import with_cross_module_secret_sharing

# ----------------------- #

_TRUTHY_ENV = frozenset({"1", "true", "yes"})

# ....................... #


def _trace_from_env() -> bool:
    value = os.environ.get("FORZE_DEPS_TRACE", "").strip().lower()

    return value in _TRUTHY_ENV


# ....................... #


def _runtime_trace_from_env() -> bool:
    value = os.environ.get("FORZE_RUNTIME_TRACE", "").strip().lower()

    return value in _TRUTHY_ENV


# ....................... #


def _resolve_resolution_tracer(
    registry_value: ResolutionTracer | None,
    freeze_kw: bool | None,
) -> ResolutionTracer:
    if registry_value is not None:
        return registry_value

    if freeze_kw is not None:
        return resolution_tracer_from_flag(freeze_kw)

    return resolution_tracer_from_flag(_trace_from_env())


# ....................... #


def _resolve_runtime_tracer(
    registry_value: RuntimeTracer | None,
    freeze_kw: bool | None,
) -> RuntimeTracer:
    if registry_value is not None:
        return registry_value

    if freeze_kw is not None:
        return runtime_tracer_from_flag(freeze_kw)

    return runtime_tracer_from_flag(_runtime_trace_from_env())


# ....................... #


def _declares(provider: object, protocol: type, method: str) -> bool:
    """Whether *provider* implements *protocol*: an instance whose attribute of that name is
    a method bound to it. The protocol check reads only the attribute's name, so a class
    registered as a factory, which carries the method unbound, declares nothing, and nor
    does a field of that name, even one holding a callable."""

    if isinstance(provider, type) or not isinstance(provider, protocol):
        return False

    bound = getattr(provider, method, None)

    return inspect.ismethod(bound) and bound.__self__ is provider


# ....................... #


def _refuse_unbound_requirements(store: ProviderStore) -> None:
    """Refuse a store where a registered provider declares a requirement nothing satisfies.

    A requirement is satisfied as resolution would satisfy it: its route is registered for the
    key, or a plain registration of the key is. The spec inventory is not consulted; it is
    attached after the freeze, and reconciliation reports a route it refuses.

    :raises CoreException: ``configuration`` (``dependency_requirement_unbound``), naming every
        unbound frame by key and route, then each remedy once.
    """

    unbound: set[str] = set()
    remedies: dict[str, None] = {}

    for key, route, provider in store.providers():
        if not _declares(provider, DeclaresRequirements, "requirements"):
            continue

        for requirement in cast(DeclaresRequirements, provider).requirements():
            if store.exists(requirement.key, route=requirement.route) or store.exists(
                requirement.key
            ):
                continue

            where = f"on route '{route}'" if route is not None else "as a plain registration"
            unbound.add(
                f"'{key.name}' {where} resolves '{requirement.key.name}' on route "
                f"'{requirement.route}', which is not registered and has no plain fallback."
            )
            remedies.setdefault(requirement.remedy)

    if unbound:
        raise exc.configuration(
            " ".join((*sorted(unbound), *remedies)),
            code="dependency_requirement_unbound",
        )


# ....................... #


def _implementers(
    modules: Iterable[DepsModule], store: ProviderStore, protocol: type, method: str
) -> list[Any]:
    """The modules that implement *protocol*, then each registered provider that does, for
    wiring passed as built ``Deps``, which no module carries to the freeze. An object that is
    both, or is passed or registered more than once, counts once."""

    found: list[Any] = []

    for module in modules:
        if isinstance(module, protocol) and all(module is not held for held in found):
            found.append(module)

    for _, _, provider in store.providers():
        if _declares(provider, protocol, method) and all(provider is not held for held in found):
            found.append(provider)

    return found


def _contributors(
    modules: Iterable[DepsModule], store: ProviderStore
) -> tuple[LifecycleContributor, ...]:
    """The modules and registered providers that contribute startup steps and checks."""

    return tuple(_implementers(modules, store, LifecycleContributor, "startup_expectations"))


def _framework_specs(modules: Iterable[DepsModule], store: ProviderStore) -> FrozenSpecRegistry:
    """The framework specs the modules, then the registered providers, may resolve, as one
    catalogue.

    :raises CoreException: ``configuration`` when an entry is not ``SpecSource.FRAMEWORK``, or
        when two sources name different specs, or one spec with different metadata, alike.
    """

    merged = SpecRegistry()

    for source in _implementers(modules, store, FrameworkSpecSource, "framework_specs"):
        registry = cast(FrameworkSpecSource, source).framework_specs()

        if foreign := sorted(
            entry.ref.label()
            for entry in registry.freeze().entries
            if entry.source is not SpecSource.FRAMEWORK
        ):
            raise exc.configuration(
                f"{type(source).__name__}.framework_specs() returns {foreign}, which are not "
                "catalogued as SpecSource.FRAMEWORK. Only specs forze ships are validated "
                "without the application's registry.",
                code="framework_spec_not_framework",
            )

        merged.merge(registry)

    return merged.freeze()


def _provider_findings(store: ProviderStore) -> Iterator[WiringFinding]:
    """The posture findings registered providers report, for wiring passed as built ``Deps``,
    which no module carries to the freeze."""

    for _, _, provider in store.providers():
        if _declares(provider, PostureAware, "posture_findings"):
            yield from cast(PostureAware, provider).posture_findings()


# ....................... #


def _crypto_evidence(
    modules: Iterable[DepsModule], store: ProviderStore
) -> Iterator[CryptoEvidence]:
    """The crypto evidence every module and registered provider reports, the posture
    collection's shape: a provider displaced by another registration reports nothing.

    Secret uses are compared across every module and provider, so a secret shared across
    purposes is visible even when the components sit in different modules."""

    evidence: list[CryptoEvidence] = []
    secret_uses: list[CryptoSecretUse] = []

    for source in (*modules, *(provider for _, _, provider in store.providers())):
        if _declares(source, CryptoEvidenceSource, "crypto_evidence"):
            evidence.extend(cast(CryptoEvidenceSource, source).crypto_evidence())

        if _declares(source, CryptoSecretUser, "crypto_secret_uses"):
            secret_uses.extend(cast(CryptoSecretUser, source).crypto_secret_uses())

    yield from with_cross_module_secret_sharing(evidence, secret_uses)


# ....................... #


def _crypto_policy(store: ProviderStore) -> CryptoPolicy | None:
    if not store.exists(CryptoPolicyDepKey):
        return None

    policy = store.get_provider(CryptoPolicyDepKey)

    if not isinstance(policy, CryptoPolicy):  # pyright: ignore[reportUnnecessaryIsInstance]
        raise exc.configuration(
            f"'{CryptoPolicyDepKey.name}' must be registered as a CryptoPolicy instance.",
            code="core.crypto.policy_declaration",
        )

    return policy


# ....................... #


def _refuse_unpermitted_suites(
    modules: Iterable[DepsModule], store: ProviderStore, policy: CryptoPolicy
) -> None:
    """Refuse a suite a module or registered provider uses that *policy* does not permit for
    that operation. Not a finding: ``suites`` states what each operation may use, which no
    ``mode`` relaxes, so no posture or ``Exempt`` is consulted.

    :raises CoreException: ``configuration`` (``core.crypto.policy_denied``), naming the
        component, the operation and a catalogued suite.
    """

    for source in (*modules, *(provider for _, _, provider in store.providers())):
        if not _declares(source, CryptoSuiteUser, "crypto_suite_uses"):
            continue

        for use in cast(CryptoSuiteUser, source).crypto_suite_uses():
            if policy.permits(use.operation, use.suite):
                continue

            # As everywhere else, an uncatalogued id is not echoed; no policy can permit one.
            if use.suite in SUITE_CATALOGUE:
                named, fix = use.suite, "add it to the policy's suites, or configure"
            else:
                named, fix = "a suite outside the catalogue", "configure"

            raise exc.configuration(
                f"Crypto policy {policy.name!r} does not permit {named} for {use.operation}, "
                f"which {use.component} uses: {fix} the component with a suite the policy "
                "permits",
                code="core.crypto.policy_denied",
            )


# ....................... #


def _assess_crypto(
    modules: Iterable[DepsModule], store: ProviderStore
) -> tuple[CryptoAssessment, tuple[WiringFinding, ...]]:
    """Assess the reported crypto evidence against the registered policy, if any.

    Returns the assessment and the findings it escalates: a test double, non-system entropy or
    a suite awaiting review always, and under an ``enforce`` policy every finding that does
    not pass. Each finding that does not pass is logged once, in either mode, without values.
    A suite a component uses that the policy does not permit is refused first
    (:func:`_refuse_unpermitted_suites`).
    """

    evidence = list(_crypto_evidence(modules, store))
    policy = _crypto_policy(store)

    if policy is not None:
        _refuse_unpermitted_suites(modules, store, policy)

    findings = [synthetic_finding(record.component) for record in evidence if record.synthetic]
    secret_entropy = current_secret_entropy()

    if type(secret_entropy) is not SystemSecretEntropy:
        evidence.append(
            CryptoEvidence(
                component="entropy.secret",
                purpose=CryptoPurpose.BEARER_SECRET,
                implementation=type(secret_entropy).__qualname__,
                synthetic=True,
            )
        )
        findings.append(
            WiringFinding(
                source="crypto",
                target="crypto:entropy.secret",
                rule="durable-secret entropy is not the system CSPRNG",
            )
        )

    if isinstance(current_entropy_source(), SeededEntropySource):
        findings.append(
            WiringFinding(
                source="crypto",
                target="crypto:entropy.replayable",
                rule="replayable entropy is seeded",
            )
        )

    named = {
        suite_id
        for record in evidence
        for suite_id in (
            record.configured_suite,
            record.negotiated_suite,
            *(suite_id for suite_id, count in record.observed_suites.items() if count > 0),
        )
        if suite_id is not None
    }

    if policy is not None:
        for requirement in policy.requirements:
            named |= requirement.permitted_suites or frozenset()
            named |= requirement.legacy_suites

        for allowed in (policy.suites or {}).values():
            named |= allowed

    findings.extend(
        WiringFinding(
            source="crypto",
            target=f"crypto:review_required:{suite_id}",
            rule="suite awaits independent review",
            exemptable=False,
        )
        for suite_id in sorted(named & REVIEW_REQUIRED)
    )
    assessment = assess(policy, evidence, now=utcnow())

    for finding in assessment.findings:
        if policy is None or finding.status not in ("fail", "unknown"):
            continue

        target = f"crypto:{finding.requirement}"

        if finding.component is not None:
            target = f"{target}:{finding.component}"

        # No colon after the target: the log scrubber masks a value after a colon that follows
        # a word such as ``api_key`` or ``token``, which component names carry.
        _logger.warning(
            "Crypto finding %s is %s (%s) under crypto policy %s, in %s mode",
            target,
            finding.status,
            finding.reason,
            policy.name,
            policy.mode,
        )

        if policy.mode == "enforce":
            findings.append(
                WiringFinding(
                    source="crypto",
                    target=target,
                    rule=f"{finding.status}: {finding.reason} under crypto policy {policy.name}",
                )
            )

    return assessment, tuple(findings)


# ....................... #


def _report_fallbacks(store: ProviderStore) -> None:
    """Log the fallback report for a hybrid wiring (fallback + real modules in one context).

    Only a genuinely hybrid store logs: a pure-mock context (everything fallback) and a
    production one (nothing fallback) are silent. This is the visibility that keeps the
    relaxed merge honest — a route the real module never registered is served by the
    fallback instead of failing, so the context says so at freeze rather than never.
    """

    report = store.fallback_report()

    if not report.hybrid:
        return

    # The catch-all set is named in full at info: those are the keys where a mistyped route
    # resolves to the fallback instead of failing. The bulk fallback-served list (every
    # plane nobody wired for real — ~80 keys under the mock) stays at debug.
    _logger.info(
        "Hybrid deps wiring: %s fallback-served entry(ies), %s shadowed by real modules%s%s",
        len(report.served_names()),
        len(report.shadowed),
        f"; shadowed: {', '.join(report.shadowed_names())}" if report.shadowed else "",
        (
            f"; catch-all behind real routes: {', '.join(report.catch_all_names())}"
            if report.catch_all
            else ""
        ),
    )
    _logger.debug("Hybrid deps wiring detail:\n%s", report.describe())


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class DepsRegistry:
    """Authoring registry for dependency providers.

    Collects :class:`DepsModule` callables and registration :class:`Deps` blobs,
    then :meth:`freeze` merges them into a :class:`FrozenDepsRegistry`.
    """

    modules: tuple[DepsModule, ...] = attrs.field(factory=tuple)
    """Modules to invoke when freezing."""

    deps: tuple[Deps, ...] = attrs.field(factory=tuple)
    """Registration deps blobs to include when freezing."""

    resolution_tracer: ResolutionTracer | None = attrs.field(default=None)
    """When set, used when resolving (overrides env and freeze kwargs)."""

    runtime_tracer: RuntimeTracer | None = attrs.field(default=None)
    """When set, used when resolving (overrides env and freeze kwargs)."""

    interceptors: PortInterceptorChain = attrs.field(factory=tuple)
    """Deps-scoped port interceptors applied to every resolved configurable port."""

    otel_port_tracer: Any = attrs.field(default=None)
    """When set (via :meth:`with_otel_port_spans`), every resolved configurable port emits a per-call
    OpenTelemetry client span through this tracer (an OTel ``Tracer``)."""

    # ....................... #

    @classmethod
    def from_modules(cls, *modules: DepsModule) -> Self:
        """Create a registry from modules."""

        return cls(modules=modules)

    # ....................... #

    @classmethod
    def from_deps(cls, *deps: Deps) -> Self:
        """Create a registry from registration deps blobs."""

        return cls(deps=deps)

    # ....................... #

    def with_modules(self, *modules: DepsModule) -> Self:
        """Return a new registry with additional modules appended."""

        _logger.trace(
            "Appending %s module(s) to deps registry with %s existing module(s)",
            len(modules),
            len(self.modules),
        )

        return attrs.evolve(self, modules=(*self.modules, *modules))

    # ....................... #

    def with_deps(self, *deps: Deps) -> Self:
        """Return a new registry with additional registration deps appended."""

        _logger.trace(
            "Appending %s deps blob(s) to registry with %s existing blob(s)",
            len(deps),
            len(self.deps),
        )

        return attrs.evolve(self, deps=(*self.deps, *deps))

    # ....................... #

    def with_tracing(
        self,
        *,
        resolution: bool | ResolutionTracer | None = None,
        runtime: bool | RuntimeTracer | None = None,
        capture_values: bool = False,
    ) -> Self:
        """Return a registry that attaches tracers when :meth:`freeze` runs.

        *capture_values* (DST-only) makes the runtime tracer capture redaction-applied call values
        onto the trace for value-level invariants; off by default so production stays id-only.
        """

        updates: dict[str, ResolutionTracer | RuntimeTracer] = {}

        if resolution is not None:
            updates["resolution_tracer"] = (
                resolution
                if isinstance(resolution, ResolutionTracer)
                else resolution_tracer_from_flag(resolution)
            )

        if runtime is not None:
            updates["runtime_tracer"] = (
                runtime
                if isinstance(runtime, RuntimeTracer)
                else runtime_tracer_from_flag(runtime, capture_values=capture_values)
            )

        return attrs.evolve(self, **updates)  # type: ignore[arg-type]

    # ....................... #

    def with_otel_port_spans(self, *, tracer: "Tracer | None" = None) -> Self:
        """Return a registry that emits a per-call OpenTelemetry **client span** for every resolved
        configurable port (a child of the operation span — see ``instrument_operations``).

        Production observability: in a hexagonal app every external call is a port, so this turns the
        port seam into a complete outbound-I/O trace. Opt in once at assembly. *tracer* defaults to the
        global ``trace.get_tracer("forze")`` (configure the OTel SDK + exporter in your app); pass one
        explicitly to target a specific provider. Independent of ``with_tracing`` (the dev DST buffer).
        """

        from opentelemetry import trace

        return attrs.evolve(self, otel_port_tracer=tracer or trace.get_tracer("forze"))

    # ....................... #

    def with_interceptors(self, *interceptors: PortInterceptor) -> Self:
        """Return a registry that wraps every resolved configurable port in *interceptors*.

        Interceptors run as an ordered chain (first = outermost) inside the resilience
        port-policy wrap. Production registers none (the port is returned bare).
        """

        return attrs.evolve(self, interceptors=(*self.interceptors, *interceptors))

    # ....................... #

    def with_port_logging(self, *, logger: "Logger | None" = None) -> Self:
        """Return a registry that logs every resolved configurable port call.

        Registers a :class:`~forze.application.execution.interception.LoggingInterceptor`
        so all outbound I/O logs uniformly ``(surface, route, op, duration)`` under
        ``forze.integrations.<domain>`` (or *logger*). Volume-safe: a successful call
        logs at ``trace`` (a no-op in production unless trace is configured). Opt in once
        at assembly, alongside ``with_otel_port_spans``.
        """

        from ..interception import LoggingInterceptor

        return self.with_interceptors(LoggingInterceptor(logger=logger))

    # ....................... #

    def freeze(
        self,
        *,
        trace_resolution: bool | None = None,
        trace_runtime: bool | None = None,
    ) -> FrozenDepsRegistry:
        """Freeze merged providers and tracer policy into a frozen registry."""

        _logger.trace(
            "Freezing dependency registry from %s module(s)",
            len(self.modules),
        )

        resolution_tracer = _resolve_resolution_tracer(
            self.resolution_tracer,
            trace_resolution,
        )
        runtime_tracer = _resolve_runtime_tracer(
            self.runtime_tracer,
            trace_runtime,
        )

        built: list[Deps] = []
        # Read once, here, while the modules are still in hand: the frozen registry keeps
        # providers, not modules, and both posture gates read from what it keeps.
        findings = tuple(
            finding
            for module in self.modules
            if isinstance(module, PostureAware)
            for finding in module.posture_findings()
        )
        for i, module in enumerate(self.modules, 1):
            module_deps = module()
            _logger.trace(
                "Built deps module #%s with %s dependency(ies)",
                i,
                module_deps.count(),
            )
            built.append(module_deps)

        for i, dep in enumerate(self.deps, 1):
            _logger.trace(
                "Adding registration deps #%s with %s dependency(ies)",
                i,
                dep.count(),
            )
            built.append(dep)

        if not built:
            store: ProviderStore = ProviderStore()
        else:
            store = ProviderStore.merge(*(d.store for d in built))

        _refuse_unbound_requirements(store)
        contributors = _contributors(self.modules, store)
        framework_specs = _framework_specs(self.modules, store)
        crypto_assessment, crypto_findings = _assess_crypto(self.modules, store)
        # A module and the providers it registered may report one finding; keep the first,
        # unexemptable if any copy is, so an exemptable copy reported earlier cannot lift it.
        unique: dict[tuple[str, str], WiringFinding] = {}

        for finding in (*findings, *_provider_findings(store), *crypto_findings):
            key = (finding.target, finding.rule)
            held = unique.setdefault(key, finding)

            if held.exemptable and not finding.exemptable:
                unique[key] = attrs.evolve(held, exemptable=False)

        findings = tuple(unique.values())
        _report_fallbacks(store)

        return FrozenDepsRegistry(
            store=store,
            resolution_tracer=resolution_tracer,
            runtime_tracer=runtime_tracer,
            interceptors=self.interceptors,
            otel_port_tracer=self.otel_port_tracer,
            posture_findings=findings,
            lifecycle_contributors=contributors,
            framework_specs=framework_specs,
            crypto_assessment=crypto_assessment,
        )
