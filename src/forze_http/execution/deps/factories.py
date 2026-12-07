"""HTTP service dep factories."""

from collections.abc import Callable, Mapping
from typing import final
from uuid import UUID

import attrs

from forze.application.contracts.http import (
    HttpServiceDepKey,
    HttpServiceDepPort,
    HttpServiceSpec,
)
from forze.application.contracts.secrets import SecretRef, SecretsDepKey
from forze.application.contracts.transport import transport_guard_of
from forze.application.execution import ExecutionContext
from forze.base.exceptions import exc
from forze_http.adapters.http_service import HttpServiceAdapter
from forze_http.adapters.http_transport import HttpServiceTransport
from forze_http.execution.deps.configs import HttpServiceConfig
from forze_http.execution.deps.keys import HttpClientDepKey
from forze_http.kernel.client import HttpClientPort, RoutedHttpClient

# ----------------------- #


@final
@attrs.define(slots=True, kw_only=True)
class ConfigurableHttpService(HttpServiceDepPort):
    """Configurable httpx HTTP service adapter."""

    config: HttpServiceConfig = attrs.field(
        validator=attrs.validators.instance_of(HttpServiceConfig),
    )

    _service_routed: dict[int, RoutedHttpClient] = attrs.field(init=False, factory=dict)
    """The tenant-routed client for each execution context, keyed by the id of its invocation
    context: the client reads each call's tenant there and admits legs under that context's
    guard. The client's tenant accessor keeps the invocation context alive, so the id stays
    unique while the entry does."""

    # ....................... #

    def __call__(
        self,
        ctx: ExecutionContext,
        spec: HttpServiceSpec,
    ) -> HttpServiceAdapter:
        client = self._resolve_client(ctx, spec)

        return HttpServiceAdapter(
            client=client,
            config=self.config,
            spec=spec,
        )

    # ....................... #

    def _resolve_client(
        self,
        ctx: ExecutionContext,
        spec: HttpServiceSpec,
    ) -> HttpClientPort:
        dep_client = ctx.deps.provide(HttpClientDepKey)

        if not self.config.tenant_aware:
            return dep_client

        if self.config.secret_ref_for_tenant is not None:
            return self._routed_client(ctx, str(spec.name), self.config.secret_ref_for_tenant)

        if isinstance(dep_client, RoutedHttpClient):
            return dep_client

        raise exc.configuration(
            "tenant_aware HTTP service requires secret_ref_for_tenant on the service "
            "config or a RoutedHttpClient registered at HttpClientDepKey",
        )

    # ....................... #

    def _routed_client(
        self,
        ctx: ExecutionContext,
        name: str,
        secret_ref_for_tenant: Callable[[UUID], SecretRef] | Mapping[UUID, SecretRef],
    ) -> RoutedHttpClient:
        # shortcut: a context that never shuts down (a wiring check's) keeps its unstarted
        # client, which holds no connection; key by something else if contexts become per call.
        key = id(ctx.inv_ctx)
        routed = self._service_routed.get(key)

        if routed is None:
            guard = transport_guard_of(ctx.deps)
            routed = self._service_routed.setdefault(
                key,
                RoutedHttpClient(
                    secrets=ctx.deps.provide(SecretsDepKey),
                    secret_ref_for_tenant=secret_ref_for_tenant,
                    tenant_provider=ctx.inv_ctx.get_tenant,
                    backend=f"http.{name}",
                    # A tenant-routed service learns its URL from each tenant's secret, so
                    # the config's own cleartext check never sees one. The declaration
                    # travels with the client instead, and the check runs per tenant.
                    egress_sensitive=self.config.egress_sensitive,
                    # One routed client per service, so its tenants' legs carry the
                    # service's target, which an existing exemption already names.
                    transport_guard=guard,
                    transport_target=f"http_service:{name}",
                ),
            )

        return routed

    # ....................... #

    async def startup(self, ctx: ExecutionContext, name: str) -> None:
        """Start the tenant-routed client of *ctx*, building it if no call has.

        A service without ``secret_ref_for_tenant`` builds no client, so there is nothing to start.

        :param ctx: The runtime's context, which owns the client.
        :param name: The service's name, the route this factory is registered under.
        """

        if self.config.secret_ref_for_tenant is not None:
            await self._routed_client(ctx, name, self.config.secret_ref_for_tenant).startup()

    async def close(self, ctx: ExecutionContext) -> None:
        """Close the tenant-routed client of *ctx*, if one was built, and forget it.

        Another runtime's client stays open until that runtime shuts down.

        :param ctx: The runtime's context, which owns the client.
        """

        routed = self._service_routed.pop(id(ctx.inv_ctx), None)

        if routed is not None:
            await routed.close()


# ....................... #


def http_service_transport(ctx: ExecutionContext, spec: HttpServiceSpec) -> HttpServiceTransport:
    """An httpx transport for a vendor SDK, over the declared HTTP service *spec*.

    Resolved through the service's dep key, the way ``ctx.http.service(spec)`` is: the same
    config, so the same egress acknowledgement already passed at wiring, and the same client,
    routed per tenant when the service is. Pass it as ``httpx.AsyncClient(transport=...)``.

    :param ctx: The execution context the service is wired in.
    :param spec: The declared service the SDK's requests go through.
    :returns: A transport holding every request to the service's base URL or tenant route.
    :raises CoreException: ``configuration`` when *spec* is not wired as a ``forze_http``
        service — undeclared, outside the spec inventory, or served by another backend.
    """

    if ctx.deps.inventory_guard is not None:
        ctx.deps.inventory_guard(HttpServiceDepKey.name, str(spec.name))

    factory = ctx.deps.provide(HttpServiceDepKey, route=spec.name)

    if not isinstance(factory, ConfigurableHttpService):
        raise exc.configuration(
            f"HTTP service {str(spec.name)!r} is not wired through forze_http, so there is "
            "no declared route to send an SDK's requests through",
        )

    adapter = factory(ctx, spec)

    return HttpServiceTransport(client=adapter.client, config=adapter.config, spec=spec)
