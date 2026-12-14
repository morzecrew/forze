"""HTTP dependency module for the application kernel."""

from collections.abc import Iterator
from typing import TYPE_CHECKING, Any, final

import attrs

from forze.application.contracts.deps import Deps, DepsModule, merge_deps, routed_from_mapping
from forze.application.contracts.execution import LifecycleHook, LifecycleStep
from forze.application.contracts.http import HttpServiceDepKey
from forze.application.contracts.inventory import FrozenSpecRegistry
from forze.application.contracts.tenancy import warn_integration_routes
from forze.application.contracts.transport import transport_guard_of
from forze.application.execution import ExecutionContext, WiringFinding
from forze.base.primitives import MappingConverter, StrKeyMapping
from forze_http.execution._logger import logger
from forze_http.execution.deps._warnings import HTTP_SERVICE_WARNING
from forze_http.execution.deps.configs import HttpServiceConfig
from forze_http.execution.deps.factories import ConfigurableHttpService
from forze_http.execution.deps.keys import HttpClientDepKey
from forze_http.kernel.client import HttpClient, HttpClientPort, RoutedHttpClient
from forze_http.kernel.client.transport import leg

if TYPE_CHECKING:
    from forze.application.execution.lifecycle import FrozenLifecyclePlan

# ----------------------- #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class _ServiceTransportHook(LifecycleHook):
    """Judges each static service's leg, under ``http_service:<name>``."""

    client: HttpClientPort
    services: tuple[tuple[str, str], ...]
    """Each static service's name and base URL."""

    async def __call__(self, ctx: ExecutionContext) -> None:
        guard = transport_guard_of(ctx.deps)

        if isinstance(self.client, RoutedHttpClient):
            # Its tenants judge each service's URL as a destination of their own: under the
            # runtime's guard, even where the client started before the runtime did.
            await self.client.adopt_transport(transport_guard=guard)

        for name, base_url in self.services:
            target = f"http_service:{name}"

            if isinstance(self.client, HttpClient):
                # Judged with the client's own transport facts, now or when it opens, under the
                # runtime's guard even where the client opened before the runtime did.
                self.client.admit_service(base_url, target=target, transport_guard=guard)

            elif not isinstance(self.client, RoutedHttpClient):
                # A client forze did not build: whatever carries the leg is unknown to it.
                guard.admit(leg(base_url, target=target, guard=guard, injected=True))


def _tenant_services(
    ctx: ExecutionContext, names: tuple[str, ...]
) -> Iterator[tuple[str, ConfigurableHttpService]]:
    """Each named service's factory, where ``forze_http`` serves its route."""

    for name in names:
        factory = ctx.deps.provide(HttpServiceDepKey, route=name)

        if isinstance(factory, ConfigurableHttpService):
            yield name, factory


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class _TenantServiceStartupHook(LifecycleHook):
    """Starts each tenant-routed service's client, for the runtime's context."""

    services: tuple[str, ...]
    """Each service with its own ``secret_ref_for_tenant``."""

    async def __call__(self, ctx: ExecutionContext) -> None:
        for name, factory in _tenant_services(ctx, self.services):
            await factory.startup(ctx, name)


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class _TenantServiceShutdownHook(LifecycleHook):
    """Closes each tenant-routed service's client, for the runtime's context."""

    services: tuple[str, ...]
    """Each service with its own ``secret_ref_for_tenant``."""

    async def __call__(self, ctx: ExecutionContext) -> None:
        errors: list[Exception] = []

        # One client failing to close must not leave the others' pools open.
        for _, factory in _tenant_services(ctx, self.services):
            try:
                await factory.close(ctx)

            except Exception as e:
                errors.append(e)

        if len(errors) == 1:
            raise errors[0]

        if errors:
            raise ExceptionGroup("HTTP tenant client close failed", errors) from errors[0]


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class HttpDepsModule(DepsModule):
    """Registers httpx client and HTTP service ports."""

    client: HttpClientPort
    """Pre-constructed httpx client (single base URL or routed)."""

    services: StrKeyMapping[HttpServiceConfig] | None = attrs.field(
        default=None,
        converter=MappingConverter.to_str_key_frozen,  # type: ignore[misc]
    )
    """Mapping from :class:`~forze.application.contracts.http.HttpServiceSpec` name to config."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        warn_integration_routes(
            integration="HTTP",
            routes=self.services,
            warning=HTTP_SERVICE_WARNING,
            log_warning=logger.warning,
        )

    # ....................... #

    def __call__(self) -> Deps:
        plain: dict[Any, Any] = {HttpClientDepKey: self.client}
        plain_deps = Deps.plain(plain)
        service_deps = Deps()

        if self.services:
            service_deps = routed_from_mapping(
                self.services,
                bindings=[(HttpServiceDepKey, ConfigurableHttpService)],
            )

        return merge_deps(plain_deps, service_deps)

    # ....................... #

    def lifecycle_steps(
        self,
        specs: FrozenSpecRegistry | None,
        plan: "FrozenLifecyclePlan",
        framework: FrozenSpecRegistry,
    ) -> tuple[LifecycleStep, ...]:
        """One step judging every static service's leg, after the client opens, and one
        starting and closing the client of every service with its own
        ``secret_ref_for_tenant``.

        Without such services it adds nothing.
        """

        from ..lifecycle.pool import HTTP_CLIENT_CAPABILITY

        configs = sorted((self.services or {}).items())
        services = tuple(
            (str(name), config.base_url)
            for name, config in configs
            if not config.tenant_aware and config.base_url is not None
        )
        tenant_services = tuple(
            str(name)
            for name, config in configs
            if config.tenant_aware and config.secret_ref_for_tenant is not None
        )
        steps: list[LifecycleStep] = []

        if services:
            steps.append(
                LifecycleStep(
                    id=f"http_service_transport:{','.join(name for name, _ in services)}",
                    startup=_ServiceTransportHook(client=self.client, services=services),
                    after=(HTTP_CLIENT_CAPABILITY,),
                )
            )

        if tenant_services:
            steps.append(
                LifecycleStep(
                    id=f"http_service_tenants:{','.join(tenant_services)}",
                    startup=_TenantServiceStartupHook(services=tenant_services),
                    shutdown=_TenantServiceShutdownHook(services=tenant_services),
                )
            )

        return tuple(steps)

    def startup_expectations(
        self,
        specs: FrozenSpecRegistry | None,
        plan: "FrozenLifecyclePlan",
        framework: FrozenSpecRegistry,
    ) -> tuple[WiringFinding, ...]:
        """None: the step :meth:`lifecycle_steps` adds judges every static service."""

        return ()

    # ....................... #

    def posture_findings(self) -> tuple[WiringFinding, ...]:
        """One finding per service that would send a secret over plaintext HTTP.

        A tenant-routed service that sets ``allow_cleartext_credentials`` is one: its tenants'
        URLs are not known at wiring. The same condition its config warns about when
        constructed, reported so a production
        posture can refuse it. Exempt a service by its target — ``http_service:<name>`` — with
        the reason, a service mesh terminating TLS in a sidecar being the usual one.
        """

        return tuple(
            WiringFinding(
                source="forze_http",
                target=f"http_service:{name}",
                rule="sends a credential or declared-sensitive data over plaintext http",
            )
            for name, config in (self.services or {}).items()
            if config.sends_secrets_in_cleartext
        )
