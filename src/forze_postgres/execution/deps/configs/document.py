"""Postgres document execution configs."""

from collections.abc import Mapping
from typing import Any, Literal

import attrs

from forze.application.contracts.tenancy import TenantAwareIntegrationConfig
from forze.base.validators import require_bool_flags
from forze_postgres.kernel.relation import RelationSpec, coerce_relation_spec

from ....kernel.gateways import PostgresBookkeepingStrategy

# ----------------------- #


def _optional_relation_spec(value: object) -> RelationSpec | None:
    if value is None:
        return None

    return coerce_relation_spec(value)


# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class PostgresReadOnlyDocumentConfig(TenantAwareIntegrationConfig):
    """Configuration for a Postgres read-only document."""

    read: RelationSpec = attrs.field(converter=coerce_relation_spec)
    """Read relation (schema, table / view / materialized view) or resolver."""

    nested_field_hints: Mapping[str, Any] | None = None
    """Optional Python types for dot-separated filter/sort paths (see integration docs)."""

    batch_size: int = 200
    """Chunk size for bulk writes and internal chunked offset reads."""

    read_validation: Literal["strict", "trusted"] = "strict"
    """How SELECT rows are turned into read models (``trusted`` rejects unknown columns up front, then validates like ``strict``)."""

    param_namespace: str = "forze"
    """Prefix for query-parameter session settings on a parametrized read: a bound field ``window``
    is applied as ``set_config('<param_namespace>.window', …, true)`` and the relation reads it via
    ``current_setting('<param_namespace>.window')``. Only used when the spec declares
    ``query_params``."""

    rls: bool = False
    """Whether the relation has row-level security: every statement on it carries the deps
    module's ``session_settings``, in a transaction, and the table is checked once for RLS
    being active. Needs ``session_settings`` on the module."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        super().__attrs_post_init__()

        require_bool_flags(self, "rls")


# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class PostgresDocumentConfig(PostgresReadOnlyDocumentConfig):  # type: ignore[no-untyped-def]
    """Configuration for a Postgres read-write document."""

    write: RelationSpec = attrs.field(converter=coerce_relation_spec)
    """Write relation (schema, table) or resolver."""

    bookkeeping_strategy: PostgresBookkeepingStrategy
    """Bookkeeping strategy."""

    history: RelationSpec | None = attrs.field(
        default=None,
        converter=_optional_relation_spec,
    )
    """History relation (schema, table) or resolver, when history is enabled on the spec."""

    conflict_target: tuple[str, ...] | None = None
    """``ON CONFLICT`` column(s) for ensure/upsert; omitted means infer PK from catalog."""

    set_based_batch_size: int = 2_000
    """Rows per chunk of a set-based ``upsert_many``. Each chunk costs a few statements, and a
    statement-level trigger fires once per statement, so it takes larger chunks than
    ``batch_size``. Above a few thousand rows the client spends more per row again."""
