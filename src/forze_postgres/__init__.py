"""PostgreSQL integration for Forze."""

from ._compat import require_psycopg

require_psycopg()

# ....................... #

from .adapters import (
    PostgresRotatingCredentialStore,
    PostgresRotationTarget,
    PostgresSchemaTenantProvisioner,
    PostgresTenantRoleLogin,
)
from .execution import (
    POSTGRES_CLIENT_CAPABILITY,
    DeliveryLogRotation,
    FtsEngine,
    PgroongaAuto,
    PgroongaEngine,
    PgroongaPlan,
    PgroongaScoreVersion,
    PostgresClientDepKey,
    PostgresDepsModule,
    PostgresDistributedLockConfig,
    PostgresDocumentConfig,
    PostgresDocumentSchemaSpec,
    PostgresFederatedSearchConfig,
    PostgresHubSearchConfig,
    PostgresHubSearchMemberConfig,
    PostgresLifecycleModule,
    PostgresPrincipalEpochConfig,
    PostgresReadOnlyDocumentConfig,
    PostgresRotatingCredentialsConfig,
    PostgresSearchConfig,
    SearchEngineSpec,
    VectorEngine,
    postgres_catalog_warmup_lifecycle_step,
    postgres_counter_purge_lifecycle_step,
    postgres_delivery_log_retention_lifecycle_step,
    postgres_document_schema_spec_for_binding,
    postgres_document_schema_specs,
    postgres_document_schema_validation_lifecycle_step,
    postgres_lifecycle_step,
    postgres_owned_schema_validation_lifecycle_step,
    rotate_delivery_log,
    routed_postgres_lifecycle_step,
    validate_postgres_document_schemas,
    warm_postgres_catalog,
)
from .execution.deps.owned import OwnedRelations, owned_relations, resolve_owned_relations
from .kernel.catalog.owned import (
    BoundOwnedRelation,
    OwnedColumn,
    OwnedIndex,
    OwnedRelationShape,
    Retired,
)
from .kernel.client import (
    PostgresClient,
    PostgresClientPort,
    PostgresConfig,
    RoutedPostgresClient,
)
from .kernel.relation import (
    RelationSpec,
    coerce_relation_spec,
    require_static_relation,
)
from .settings import PostgresSettings

# ----------------------- #

__all__ = [
    "PostgresDepsModule",
    "PostgresRotationTarget",
    "PostgresRotatingCredentialStore",
    "PostgresPrincipalEpochConfig",
    "PostgresDistributedLockConfig",
    "PostgresRotatingCredentialsConfig",
    "PostgresSchemaTenantProvisioner",
    "PostgresTenantRoleLogin",
    "PostgresClient",
    "PostgresClientPort",
    "PostgresConfig",
    "PostgresSettings",
    "RoutedPostgresClient",
    "PostgresClientDepKey",
    "POSTGRES_CLIENT_CAPABILITY",
    "PostgresLifecycleModule",
    "postgres_lifecycle_step",
    "routed_postgres_lifecycle_step",
    "postgres_catalog_warmup_lifecycle_step",
    "postgres_counter_purge_lifecycle_step",
    "postgres_delivery_log_retention_lifecycle_step",
    "rotate_delivery_log",
    "DeliveryLogRotation",
    "postgres_document_schema_spec_for_binding",
    "postgres_document_schema_specs",
    "postgres_document_schema_validation_lifecycle_step",
    "postgres_owned_schema_validation_lifecycle_step",
    "warm_postgres_catalog",
    "PostgresDocumentSchemaSpec",
    "validate_postgres_document_schemas",
    "PgroongaScoreVersion",
    "PostgresDocumentConfig",
    "PostgresReadOnlyDocumentConfig",
    "PostgresSearchConfig",
    "PostgresFederatedSearchConfig",
    "PostgresHubSearchConfig",
    "PostgresHubSearchMemberConfig",
    "FtsEngine",
    "PgroongaAuto",
    "PgroongaEngine",
    "PgroongaPlan",
    "SearchEngineSpec",
    "VectorEngine",
    "RelationSpec",
    "coerce_relation_spec",
    "require_static_relation",
    "BoundOwnedRelation",
    "OwnedColumn",
    "OwnedIndex",
    "OwnedRelationShape",
    "OwnedRelations",
    "Retired",
    "owned_relations",
    "resolve_owned_relations",
]
