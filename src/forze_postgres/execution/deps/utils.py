"""Gateway factory helpers for building Postgres read, write, search, and history gateways."""

from collections.abc import Awaitable, Callable, Mapping
from typing import Any, Literal

from forze.application.contracts.document import (
    DocumentCodecs,
    DocumentWriteTypes,
    document_codecs_for_write_types,
)
from forze.application.contracts.guarantees import SerializedBy
from forze.application.contracts.querying import QueryFilterLimits
from forze.application.execution import ExecutionContext, resolve_resilience_executor
from forze.base.serialization import ModelCodec, default_model_codec
from forze_postgres.kernel.relation import RelationSpec

from ...kernel.gateways import (
    PostgresBookkeepingStrategy,
    PostgresHistoryGateway,
    PostgresQualifiedName,
    PostgresReadGateway,
    PostgresWriteGateway,
)
from .keys import PostgresClientDepKey, PostgresIntrospectorDepKey, PostgresSessionSettingsDepKey

# ----------------------- #

DocWriteTypes = DocumentWriteTypes[Any, Any, Any]

RlsWiring = tuple[
    Callable[[], Mapping[str, str]] | None,
    Callable[[PostgresQualifiedName], Awaitable[None]] | None,
]
"""A gateway's ``session_values`` and ``rls_check``: both ``None`` off an RLS route."""

# ....................... #


def rls_wiring(ctx: ExecutionContext, *, rls: bool) -> RlsWiring:
    """The session values and table check a gateway on a route with *rls* runs with."""

    if not rls:
        return None, None

    settings = ctx.deps.provide(PostgresSessionSettingsDepKey)
    client = ctx.deps.provide(PostgresClientDepKey)

    return (lambda: settings.resolve(ctx)), settings.table_check(ctx, client)


# ....................... #


def read_gw(
    ctx: ExecutionContext,
    *,
    read_type: type[Any],
    read_relation: RelationSpec,
    tenant_aware: bool,
    nested_field_hints: Mapping[str, type[Any]] | None = None,
    codec: ModelCodec[Any, Any] | None = None,
    read_validation: Literal["strict", "trusted"] = "strict",
    param_namespace: str = "forze",
    params_required: bool = False,
    lenient_read_fields: frozenset[str] = frozenset(),
    sealed_fields: frozenset[str] = frozenset(),
    filter_limits: QueryFilterLimits | None = None,
    lock_relation: RelationSpec | None = None,
    rls: bool = False,
) -> PostgresReadGateway[Any]:
    """Build a read gateway for a relation and model.

    :param ctx: Execution context for resolving client and types provider.
    :param read_type: Read type.
    :param read_relation: Read table name or resolver.
    :param tenant_aware: Whether the document is tenant-aware.
    :param param_namespace: Session-setting prefix for bound query parameters.
    :param params_required: Whether the spec declares a query-parameter contract.
    :param lenient_read_fields: Read fields not stored on the relation (dropped from
        the projection and hydrated from their model default).
    :param sealed_fields: Fields stored as ciphertext; refused as sort keys.
    :param filter_limits: The spec's filter limits; ``None`` keeps the parser's defaults.
    :param lock_relation: Write relation a locking read locks its row on, when it differs
        from *read_relation*.
    :param rls: Whether the relation has row-level security.
    :returns: Postgres read gateway.
    """

    client = ctx.deps.provide(PostgresClientDepKey)
    introspector = ctx.deps.provide(PostgresIntrospectorDepKey)
    session_values, rls_check = rls_wiring(ctx, rls=rls)

    resolved_codec = codec if codec is not None else default_model_codec(read_type)

    return PostgresReadGateway(
        relation=read_relation,
        client=client,
        model_type=read_type,
        codec=resolved_codec,
        introspector=introspector,
        tenant_provider=ctx.inv_ctx.get_tenant,
        tenant_aware=tenant_aware,
        nested_field_hints=nested_field_hints,
        read_validation=read_validation,
        param_namespace=param_namespace,
        params_required=params_required,
        lenient_read_fields=lenient_read_fields,
        sealed_fields=sealed_fields,
        filter_limits=filter_limits,
        lock_relation=lock_relation,
        session_values=session_values,
        rls_check=rls_check,
    )


# ....................... #


def _doc_history_gw(
    ctx: ExecutionContext,
    *,
    domain_type: type[Any],
    domain_codec: ModelCodec[Any, Any],
    history_relation: RelationSpec,
    write_relation: RelationSpec,
    bookkeeping_strategy: PostgresBookkeepingStrategy,
    tenant_aware: bool,
    history_codec: ModelCodec[Any, Any],
    rls: bool = False,
) -> PostgresHistoryGateway[Any]:
    """Build a history gateway for document audit trails.

    :param ctx: Execution context.
    :param domain_type: Domain type.
    :param history_relation: History table name or resolver.
    :param write_relation: Write table name or resolver.
    :param bookkeeping_strategy: Bookkeeping strategy.
    :param tenant_aware: Whether the document is tenant-aware.
    :returns: Postgres history gateway.
    """

    client = ctx.deps.provide(PostgresClientDepKey)
    introspector = ctx.deps.provide(PostgresIntrospectorDepKey)
    session_values, rls_check = rls_wiring(ctx, rls=rls)

    return PostgresHistoryGateway(
        relation=history_relation,
        target_relation=write_relation,
        strategy=bookkeeping_strategy,
        client=client,
        model_type=domain_type,
        codec=domain_codec,
        history_codec=history_codec,
        introspector=introspector,
        tenant_provider=ctx.inv_ctx.get_tenant,
        tenant_aware=tenant_aware,
        session_values=session_values,
        rls_check=rls_check,
    )


# ....................... #


def doc_write_gw(
    ctx: ExecutionContext,
    *,
    write_types: DocWriteTypes,
    write_relation: RelationSpec,
    codecs: DocumentCodecs[Any, Any, Any, Any] | None = None,
    history_relation: RelationSpec | None = None,
    history_enabled: bool = False,
    bookkeeping_strategy: PostgresBookkeepingStrategy,
    tenant_aware: bool,
    nested_field_hints: Mapping[str, type[Any]] | None = None,
    conflict_target: tuple[str, ...] | None = None,
    write_omit_fields: frozenset[str] = frozenset(),
    serialized_by: tuple[SerializedBy, ...] = (),
    serialization_scope: str = "",
    filter_limits: QueryFilterLimits | None = None,
    rls: bool = False,
) -> PostgresWriteGateway[Any, Any, Any]:
    """Build a write gateway for document CRUD with optional history.

    :param ctx: Execution context.
    :param write_types: Write types (domain, create_cmd, update_cmd).
    :param codecs: Document codec bundle from the spec. When omitted, codecs are
        derived via :func:`~forze.application.contracts.document.document_codecs_for_write_types`
        (intended for tests and direct helper use; production adapters pass
        ``spec.resolved_codecs``).
    :param write_relation: Write table (schema, name) or resolver.
    :param history_relation: Optional history table (schema, name) or resolver.
    :param history_enabled: Whether to enable history.
    :param bookkeeping_strategy: Bookkeeping strategy.
    :param tenant_aware: Whether the document is tenant-aware.
    :param conflict_target: Optional ``ON CONFLICT`` columns; ``None`` infers PRIMARY KEY.
    :param serialized_by: The spec's ``SerializedBy`` declarations, whose writes are kept apart.
    :param serialization_scope: The spec's name, carried by every lock key.
    :param filter_limits: The spec's filter limits; ``None`` keeps the parser's defaults.
    :param rls: Whether the write and history relations have row-level security.
    :returns: Postgres write gateway.
    """

    client = ctx.deps.provide(PostgresClientDepKey)
    introspector = ctx.deps.provide(PostgresIntrospectorDepKey)
    session_values, rls_check = rls_wiring(ctx, rls=rls)

    resolved_codecs = (
        codecs
        if codecs is not None
        else document_codecs_for_write_types(
            write_types,
            read=write_types["domain"],
            history_enabled=history_enabled,
        )
    )

    domain_codec = resolved_codecs.domain
    if domain_codec is None:
        msg = "Document write codecs require a domain codec"
        raise ValueError(msg)

    create_codec = resolved_codecs.create
    if create_codec is None:
        msg = "Document write codecs require a create codec"
        raise ValueError(msg)

    read = read_gw(
        ctx,
        read_type=write_types["domain"],
        read_relation=write_relation,
        tenant_aware=tenant_aware,
        nested_field_hints=nested_field_hints,
        codec=domain_codec,
        lenient_read_fields=write_omit_fields,
        filter_limits=filter_limits,
        rls=rls,
    )
    hist = None

    if history_relation is not None and history_enabled:
        history_codec = resolved_codecs.history
        if history_codec is None:
            msg = "History is enabled but no history codec is configured on the spec"
            raise ValueError(msg)

        hist = _doc_history_gw(
            ctx,
            domain_type=write_types["domain"],
            domain_codec=domain_codec,
            history_relation=history_relation,
            write_relation=write_relation,
            bookkeeping_strategy=bookkeeping_strategy,
            tenant_aware=tenant_aware,
            history_codec=history_codec,
            rls=rls,
        )

    return PostgresWriteGateway(
        relation=write_relation,
        filter_limits=filter_limits,
        client=client,
        introspector=introspector,
        model_type=write_types["domain"],
        codec=domain_codec,
        lenient_read_fields=write_omit_fields,
        write_omit_fields=write_omit_fields,
        read_gw=read,
        create_cmd_type=write_types["create_cmd"],
        update_cmd_type=write_types.get("update_cmd"),
        create_codec=create_codec,
        update_codec=resolved_codecs.update,
        history_gw=hist,
        strategy=bookkeeping_strategy,
        tenant_provider=ctx.inv_ctx.get_tenant,
        tenant_aware=tenant_aware,
        conflict_target=conflict_target,
        resilience=resolve_resilience_executor(ctx),
        serialized_by=serialized_by,
        serialization_scope=serialization_scope,
        session_values=session_values,
        rls_check=rls_check,
    )
