"""Session settings for routes with row-level security: which GUC carries which value."""

import re
from collections.abc import Awaitable, Callable, Iterable, Mapping
from types import MappingProxyType
from typing import TYPE_CHECKING, Literal, final

import attrs

from forze.base.exceptions import exc

from ...kernel.catalog.rls import PostgresRlsCheck
from ...kernel.client import PostgresClientPort, RoutedPostgresClient
from ...kernel.gateways import PostgresQualifiedName

if TYPE_CHECKING:
    from forze.application.execution.context import ExecutionContext

# ----------------------- #

SessionSource = Literal["tenant_id", "principal_id"] | Callable[["ExecutionContext"], str | None]
"""What a setting holds: the bound tenant's id, the authenticated principal's id, or what a
callable of the execution context returns (text, or ``None`` when it has nothing)."""

SESSION_VALUE_MISSING_CODE = "postgres_session_value_missing"

_CUSTOM_SETTING = re.compile(r"^[a-z_][a-z0-9_$]*(\.[a-z_][a-z0-9_$]*)+$")
"""A custom (placeholder) setting: Postgres requires a dotted ``<prefix>.<name>``."""

_BUILT_IN_SOURCES = frozenset({"tenant_id", "principal_id"})

# ....................... #


def normalize_session_settings(value: object) -> Mapping[str, SessionSource]:
    """*value* as a read-only mapping of lowercased setting names to sources.

    Postgres compares setting names case-insensitively, so two names differing only in case
    would be one setting set twice.

    :raises CoreException: ``configuration`` for a name that is not a custom ``prefix.name``
        setting, two names differing only in case, or an unknown source.
    """

    if not isinstance(value, Mapping):
        raise exc.configuration("session_settings maps setting names to their sources.")

    normalized: dict[str, SessionSource] = {}

    for name, source in value.items():  # pyright: ignore[reportUnknownVariableType]
        if not isinstance(name, str) or not _CUSTOM_SETTING.match(name.lower()):
            raise exc.configuration(
                f"session_settings name {name!r} must be a custom setting, '<prefix>.<name>'."
            )

        if name.lower() in normalized:
            raise exc.configuration(
                f"session_settings names {name!r} twice: Postgres setting names ignore case."
            )

        if not callable(source) and source not in _BUILT_IN_SOURCES:
            raise exc.configuration(
                f"session_settings[{name!r}] must be 'tenant_id', 'principal_id' or a callable "
                "of the execution context."
            )

        normalized[name.lower()] = source  # pyright: ignore[reportArgumentType]

    return MappingProxyType(normalized)


# ....................... #


def refuse_settings_under_namespaces(
    settings: Mapping[str, SessionSource], namespaces: Iterable[str]
) -> None:
    """Refuse a setting a query parameter could overwrite or reset.

    :raises CoreException: ``configuration`` naming the setting and the namespace.
    """

    for namespace in {ns.lower() for ns in namespaces}:
        for name in settings:
            if name.startswith(f"{namespace}."):
                raise exc.configuration(
                    f"session_settings name {name!r} sits under the query-parameter namespace "
                    f"{namespace!r}, where a parametrized read could overwrite or reset it."
                )


# ....................... #


@final
@attrs.define(slots=True, frozen=True)
class PostgresSessionSettings:
    """A deps module's session settings, resolved per call, with the process's RLS check."""

    settings: Mapping[str, SessionSource]
    """Lowercased setting names to their sources."""

    rls_check: PostgresRlsCheck = attrs.field(factory=PostgresRlsCheck)
    """Kept for the process, so each table is checked once."""

    # ....................... #

    @staticmethod
    def _value(source: SessionSource, ctx: "ExecutionContext") -> str | None:
        if source == "tenant_id":
            tenant = ctx.inv_ctx.get_tenant()
            return None if tenant is None else str(tenant.tenant_id)

        if source == "principal_id":
            authn = ctx.inv_ctx.get_authn()
            return None if authn is None else str(authn.principal_id)

        value = source(ctx)  # pyright: ignore[reportCallIssue]

        if value is not None and not isinstance(value, str):
            raise exc.configuration(
                f"A session setting source returned {type(value).__name__}; it must return "
                "text or None."
            )

        return value

    # ....................... #

    def resolve(self, ctx: "ExecutionContext") -> dict[str, str]:
        """Every setting's value for this call.

        :raises CoreException: ``authentication``, code ``postgres_session_value_missing``,
            naming the first setting with no value, never a value.
        """

        values: dict[str, str] = {}

        for name, source in self.settings.items():
            value = self._value(source, ctx)

            if value is None:
                raise exc.authentication(
                    f"Session setting {name!r} has no value for this call, so a route with "
                    "row level security cannot run it.",
                    code=SESSION_VALUE_MISSING_CODE,
                )

            values[name] = value

        return values

    # ....................... #

    def resolve_available(self, ctx: "ExecutionContext") -> dict[str, str]:
        """The settings that have a value for this call, skipping the rest."""

        return {
            name: value
            for name, source in self.settings.items()
            if (value := self._value(source, ctx)) is not None
        }

    # ....................... #

    def table_check(
        self, ctx: "ExecutionContext", client: PostgresClientPort
    ) -> Callable[[PostgresQualifiedName], Awaitable[None]]:
        """The check a gateway runs on the table its relation resolves to."""

        routed = isinstance(client, RoutedPostgresClient)

        async def check(table: PostgresQualifiedName) -> None:
            tenant = ctx.inv_ctx.get_tenant() if routed else None
            await self.rls_check.ensure(
                client,
                table.schema,
                table.name,
                partition=None if tenant is None else str(tenant.tenant_id),
            )

        return check
