"""Postgres lifecycle module (pool, catalog warmup, schema validation)."""

from collections.abc import Sequence
from typing import final

import attrs
from pydantic import SecretStr

from forze.application.contracts.execution import LifecycleModule, LifecycleStep
from forze.application.contracts.inventory import FrozenSpecRegistry, SpecRegistry
from forze.base.exceptions import exc
from forze.base.primitives import MappingConverter, StrKeyMapping

from ...kernel.catalog.validation.validate_schema import PostgresDocumentSchemaSpec
from ...kernel.client import (
    PostgresClientPort,
    PostgresConfig,
    RoutedPostgresClient,
)
from ..deps.configs import (
    PostgresFederatedSearchConfig,
    PostgresHubSearchConfig,
    PostgresSearchConfig,
)
from ..deps.module import PostgresDepsModule
from ..deps.owned import OwnedRelations
from .catalog_warmup import postgres_catalog_warmup_lifecycle_step
from .document_schema import (
    postgres_document_schema_specs,
    postgres_document_schema_validation_lifecycle_step,
    uncatalogued_document_routes,
)
from .owned_schema import postgres_owned_schema_validation_lifecycle_step
from .pool import postgres_lifecycle_step, routed_postgres_lifecycle_step

# ----------------------- #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class PostgresLifecycleModule(LifecycleModule):
    """Lifecycle module for Postgres client startup and optional follow-up steps."""

    client: PostgresClientPort
    """Pre-constructed client (single-DSN or routed; shared with :class:`PostgresDepsModule`)."""

    dsn: str | SecretStr | None = attrs.field(default=None, repr=False)
    """Connection DSN when :attr:`client` is not routed (required for non-routed clients)."""

    config: PostgresConfig = attrs.field(factory=PostgresConfig, repr=False)
    """Pool configuration for non-routed :func:`postgres_lifecycle_step`."""

    pool_step_name: str = "postgres_lifecycle"
    """Step id for the pool lifecycle step."""

    warmup_step_name: str = "postgres_catalog_warmup"
    """Step id for catalog warmup."""

    schema_step_name: str = "postgres_document_schema_validate"
    """Step id for document schema validation."""

    searches: StrKeyMapping[PostgresSearchConfig] | None = attrs.field(
        default=None,
        converter=MappingConverter.to_str_key_frozen,  # type: ignore[misc]
    )
    """When set, registers catalog warmup for these search routes. Pass the deps module's own
    :attr:`~..deps.module.PostgresDepsModule.searches`, so a search added there is warmed too."""

    hub_searches: StrKeyMapping[PostgresHubSearchConfig] | None = attrs.field(
        default=None,
        converter=MappingConverter.to_str_key_frozen,  # type: ignore[misc]
    )
    """When set, registers catalog warmup for hub search routes (pass the deps module's
    ``hub_searches``)."""

    federated_searches: StrKeyMapping[PostgresFederatedSearchConfig] | None = attrs.field(
        default=None,
        converter=MappingConverter.to_str_key_frozen,  # type: ignore[misc]
    )
    """When set, registers catalog warmup for federated search routes (pass the deps module's
    ``federated_searches``)."""

    schema_specs: Sequence[PostgresDocumentSchemaSpec] = attrs.field(factory=tuple)
    """When non-empty, registers document schema validation at startup over these specs. For
    every document the deps module binds, pass :attr:`documents` and :attr:`specs` instead."""

    documents: PostgresDepsModule | None = None
    """The deps module whose document routes to validate at startup, with :attr:`specs`. Every
    bound route :attr:`specs` catalogues is validated in one step, the framework-owned ones too,
    so one boot names every table that needs a migration. A bound route :attr:`specs` omits is
    left to the deps module, which sees the framework specs the deps registry collected: it
    covers a framework-owned route with its own step and refuses any other route with
    ``postgres_schema_spec_uncatalogued`` when the runtime is built, if it is one of the
    runtime's deps modules: wiring passed as built ``Deps`` gets neither. Behind a partitioned
    introspector the step covers no route, since startup binds no tenant to read a catalog for.
    Not with :attr:`schema_specs`."""

    specs: SpecRegistry | FrozenSpecRegistry | None = None
    """The spec registry describing :attr:`documents`: the one the runtime is built with, if
    any. It need not catalogue the framework-owned routes."""

    owned_schema_step_name: str = "postgres_owned_schema_validate"
    """Step id for the owned-table check."""

    owned_schema: OwnedRelations | None = None
    """When set, registers the owned-table check at startup: the store tables compared with
    forze's declarations, refusing to start when one cannot serve its adapter (RFC 0080 §5.4).
    Pass :func:`~forze_postgres.owned_relations` over the deps module the runtime wires."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        if (self.documents is None) != (self.specs is None):
            raise exc.configuration(
                "PostgresLifecycleModule takes documents and specs together: the routes to "
                "validate, and the registry that describes them.",
                code="postgres_document_schema_wiring",
            )

        if self.documents is not None and self.schema_specs:
            raise exc.configuration(
                "PostgresLifecycleModule takes documents and specs, or schema_specs, not both: "
                "documents with specs already builds the schema specs of every bound route.",
                code="postgres_document_schema_wiring",
            )

    # ....................... #

    def __call__(self) -> tuple[LifecycleStep, ...]:
        steps: list[LifecycleStep] = []

        if isinstance(self.client, RoutedPostgresClient):
            steps.append(
                routed_postgres_lifecycle_step(
                    self.pool_step_name,
                    client=self.client,
                ),
            )

        else:
            if self.dsn is None:
                raise exc.internal(
                    "dsn is required for PostgresLifecycleModule when client is not routed"
                )

            steps.append(
                postgres_lifecycle_step(
                    self.pool_step_name,
                    dsn=self.dsn,
                    config=self.config,
                ),
            )

        if self.searches or self.hub_searches or self.federated_searches:
            steps.append(
                postgres_catalog_warmup_lifecycle_step(
                    self.warmup_step_name,
                    searches=self.searches,
                    hub_searches=self.hub_searches,
                    federated_searches=self.federated_searches,
                ),
            )

        schema_specs = self.schema_specs
        uncatalogued: tuple[str, ...] = ()

        if self.documents is not None and self.specs is not None:
            registry = self.specs.freeze() if isinstance(self.specs, SpecRegistry) else self.specs
            # Recorded on the hook, not refused: only the deps module sees the framework specs.
            uncatalogued = uncatalogued_document_routes(registry, self.documents)
            schema_specs = postgres_document_schema_specs(
                registry, self.documents, exclude=uncatalogued
            )

        if schema_specs or uncatalogued:
            step = postgres_document_schema_validation_lifecycle_step(
                self.schema_step_name,
                specs=schema_specs,
                uncatalogued=uncatalogued,
            )

            # Startup binds no tenant, so a partitioned introspector reads no catalog for it.
            if (
                self.documents is not None
                and self.documents.introspector_cache_partition_key is not None
            ):
                step = attrs.evolve(step, covers=frozenset())

            steps.append(step)

        if self.owned_schema is not None:
            steps.append(
                postgres_owned_schema_validation_lifecycle_step(
                    self.owned_schema_step_name,
                    relations=self.owned_schema,
                ),
            )

        return tuple(steps)
