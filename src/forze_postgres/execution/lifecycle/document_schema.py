"""Lifecycle wiring for Postgres document schema validation."""

import inspect
from collections.abc import Iterable, Sequence
from typing import Final, NoReturn, final

import attrs

from forze.application._logger import logger
from forze.application.contracts.document import DocumentSpec
from forze.application.contracts.execution import LifecycleHook, LifecycleStep
from forze.application.contracts.inventory import FrozenSpecRegistry, SpecPlane, SpecSource
from forze.application.execution.context import ExecutionContext
from forze.application.execution.lifecycle import FrozenLifecyclePlan
from forze.base.exceptions import exc

from ...kernel.catalog.owned.documents import framework_columns_since
from ...kernel.catalog.validation.validate_bookkeeping import (
    PostgresDocumentBookkeepingSpec,
    validate_postgres_document_bookkeeping,
)
from ...kernel.catalog.validation.validate_schema import (
    PostgresDocumentSchemaSpec,
    validate_postgres_document_schemas,
)
from ...kernel.relation import is_static_relation
from ..deps.configs import PostgresDocumentConfig, PostgresReadOnlyDocumentConfig
from ..deps.document_binding import (
    postgres_document_schema_spec_for_binding,
    postgres_document_target,
)
from ..deps.keys import PostgresIntrospectorDepKey
from ..deps.module import PostgresDepsModule
from .capabilities import POSTGRES_CLIENT_CAPABILITY, POSTGRES_MIGRATIONS_CAPABILITY

# ----------------------- #

FRAMEWORK_DOCUMENT_SCHEMA_STEP: Final = "postgres_framework_document_schema_validate"
"""Step id of the validation :class:`~forze_postgres.PostgresDepsModule` adds for its
framework-owned document routes."""

# ....................... #


def postgres_document_schema_specs(
    registry: FrozenSpecRegistry,
    deps: PostgresDepsModule,
    *,
    exclude: Iterable[str] = (),
) -> tuple[PostgresDocumentSchemaSpec, ...]:
    """Build a schema spec for every document *deps* binds, from the specs *registry* holds.

    Each route in :attr:`~PostgresDepsModule.ro_documents` and
    :attr:`~PostgresDepsModule.rw_documents` is paired with the catalogued
    :class:`DocumentSpec` of the same name through
    :func:`postgres_document_schema_spec_for_binding`, so a document added to the wiring is
    validated without anyone remembering to list it.

    A route using a dynamic :class:`~forze_postgres.kernel.relation.RelationSpec` is skipped
    with a warning naming it: its relation is known only per request, and one tenant-routed
    document must not stop every other one being checked. A bound route with no catalogued
    spec is refused instead — skipping it would leave it unvalidated with nothing said, which
    is the gap this exists to close. A spec catalogued as :attr:`SpecSource.FRAMEWORK` is not
    reported for unique indexes it does not declare: the application cannot change it. A
    refusal over a missing column of a model forze ships names the forze release that added the
    column, whatever the spec is named.

    The reverse — a catalogued document no backend binds — is not checked here: inventory
    reconciliation (:func:`~forze.application.contracts.inventory.reconcile_specs`) refuses it
    when the runtime is built with a spec registry.

    :param registry: The application's spec inventory.
    :param deps: The module that binds the documents.
    :param exclude: Routes the application knowingly leaves unvalidated.
    :returns: One spec per validated document, ordered by route name.
    :raises CoreException: ``configuration``, code ``postgres_schema_spec_uncatalogued``,
        naming every bound route the registry has no document spec for; code
        ``postgres_document_route_duplicated`` when a route is both read-only and read-write.
    """

    # The deps module refuses this too, but only when it registers; here one config would win.
    if duplicated := sorted(
        str(name) for name in set(deps.ro_documents or {}) & set(deps.rw_documents or {})
    ):
        raise exc.configuration(
            f"Postgres document route(s) {duplicated} are bound both read-only and read-write.",
            code="postgres_document_route_duplicated",
            details={"routes": duplicated},
        )

    skipped = frozenset(exclude)
    bound: dict[str, PostgresReadOnlyDocumentConfig | PostgresDocumentConfig] = {
        str(name): config
        for mapping in (deps.ro_documents, deps.rw_documents)
        for name, config in (mapping or {}).items()
    }
    bindings = {name: config for name, config in bound.items() if name not in skipped}
    # Where each bound document lives, excluded or not: a declared reference points there.
    relations = {
        name: relation
        for name, config in bound.items()
        if is_static_relation(
            relation := config.write if isinstance(config, PostgresDocumentConfig) else config.read
        )
    }
    specs: list[PostgresDocumentSchemaSpec] = []
    uncatalogued: list[str] = []

    for name in sorted(bindings):
        entry = registry.find(SpecPlane.DOCUMENT, name)

        if entry is None or not isinstance(entry.spec, DocumentSpec):
            uncatalogued.append(name)
            continue

        framework = entry.source is SpecSource.FRAMEWORK

        try:
            schema_spec = postgres_document_schema_spec_for_binding(
                name,
                spec=entry.spec,  # pyright: ignore[reportUnknownArgumentType]
                config=bindings[name],
                warn_undeclared=not framework,
                bound_relations=relations,
            )
            since = framework_columns_since(entry.spec.read)  # pyright: ignore[reportUnknownArgumentType, reportUnknownMemberType]
            specs.append(attrs.evolve(schema_spec, columns_since=since) if since else schema_spec)

        except exc as e:
            if getattr(e, "code", None) != "dynamic_relation_startup_validation":
                raise

            logger.warning(
                "Postgres document schema validation skips route %r: its %s relation is a "
                "dynamic RelationSpec, known only per request.",
                name,
                (e.details or {}).get("field"),
            )

    if uncatalogued:
        _refuse_uncatalogued(
            uncatalogued,
            "Register their DocumentSpec, or pass the routes in exclude= to leave them "
            "unvalidated.",
        )

    return tuple(specs)


def _refuse_uncatalogued(routes: list[str], remedy: str) -> NoReturn:
    raise exc.configuration(
        f"Postgres binds document route(s) {routes} that the spec registry does not "
        f"catalogue, so their schema cannot be validated. {remedy}",
        code="postgres_schema_spec_uncatalogued",
        details={"routes": routes},
    )


def _bound_routes(deps: PostgresDepsModule) -> frozenset[str]:
    return frozenset(
        str(name) for mapping in (deps.ro_documents, deps.rw_documents) for name in mapping or {}
    )


def uncatalogued_document_routes(
    registry: FrozenSpecRegistry, deps: PostgresDepsModule
) -> tuple[str, ...]:
    """The document routes *deps* binds that *registry* has no document spec for, sorted."""

    missing: list[str] = []

    for route in _bound_routes(deps):
        entry = registry.find(SpecPlane.DOCUMENT, route)

        if entry is None or not isinstance(entry.spec, DocumentSpec):
            missing.append(route)

    return tuple(sorted(missing))


def refuse_uncatalogued_application_routes(
    registry: FrozenSpecRegistry, deps: PostgresDepsModule, plan: FrozenLifecyclePlan
) -> None:
    """Refuse each route *deps* binds that a :class:`PostgresDocumentSchemaValidationHook` in
    *plan* records as uncatalogued and *registry* does not catalogue as ``FRAMEWORK``.

    The lifecycle module records the routes its registry omits instead of refusing them, since
    it cannot see the framework catalogue; the default framework step covers the
    framework-owned ones, and any other is the application's to catalogue.

    :raises CoreException: ``configuration``, code ``postgres_schema_spec_uncatalogued``.
    """

    # Unwrapped, so a step a guard wraps (one replica validating) keeps its record.
    hooks = (inspect.unwrap(step.startup) for step in plan.graph.steps.values())
    recorded = {
        route
        for hook in hooks
        if isinstance(hook, PostgresDocumentSchemaValidationHook)
        for route in hook.uncatalogued
    }

    if routes := sorted(
        (recorded & _bound_routes(deps)) - framework_document_routes(registry, deps)
    ):
        _refuse_uncatalogued(
            routes, "Register their DocumentSpec in the registry PostgresLifecycleModule is given."
        )


def framework_document_routes(
    registry: FrozenSpecRegistry, deps: PostgresDepsModule
) -> frozenset[str]:
    """The document routes *deps* binds whose spec *registry* catalogues as ``FRAMEWORK``."""

    return frozenset(
        str(name)
        for mapping in (deps.ro_documents, deps.rw_documents)
        for name in mapping or {}
        if (entry := registry.find(SpecPlane.DOCUMENT, str(name))) is not None
        and entry.source is SpecSource.FRAMEWORK
    )


def framework_document_schema_step(
    registry: FrozenSpecRegistry,
    deps: PostgresDepsModule,
    *,
    covered: frozenset[str] = frozenset(),
) -> LifecycleStep | None:
    """Validation of the framework-owned document routes *deps* binds whose target is not in
    *covered*, or ``None`` when no such route has a static relation."""

    framework = frozenset(
        route
        for route in framework_document_routes(registry, deps)
        if postgres_document_target(route) not in covered
    )

    if not framework:
        return None

    specs = postgres_document_schema_specs(registry, deps, exclude=_bound_routes(deps) - framework)

    if not specs:
        return None

    return postgres_document_schema_validation_lifecycle_step(
        FRAMEWORK_DOCUMENT_SCHEMA_STEP, specs=specs
    )


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class PostgresDocumentSchemaValidationHook(LifecycleHook):
    """Startup hook that validates document relations against Pydantic models."""

    specs: Sequence[PostgresDocumentSchemaSpec]

    uncatalogued: tuple[str, ...] = ()
    """Bound routes the registry this hook was built from omits, left out of :attr:`specs`. A
    record, read by :class:`~forze_postgres.PostgresDepsModule`: it covers the framework-owned
    ones with its default step and refuses any other when the runtime is built."""

    # ....................... #

    async def __call__(self, ctx: ExecutionContext) -> None:
        introspector = ctx.deps.provide(PostgresIntrospectorDepKey)

        try:
            await validate_postgres_document_schemas(introspector, self.specs)

            bookkeeping_specs = [
                PostgresDocumentBookkeepingSpec(
                    name=s.name,
                    bookkeeping_strategy=s.bookkeeping_strategy,  # type: ignore[arg-type]
                    write_relation=s.write_relation,  # type: ignore[arg-type]
                    history_enabled=s.history_enabled,
                )
                for s in self.specs
                if s.write_relation is not None and s.bookkeeping_strategy is not None
            ]

            if bookkeeping_specs:
                await validate_postgres_document_bookkeeping(
                    introspector,
                    bookkeeping_specs,
                )

        except exc as e:
            if getattr(e, "code", None) == "introspection_partition_required":
                logger.warning(
                    "Postgres document schema validation leaves route(s) %s unchecked: the "
                    "introspector is partitioned, and startup binds no tenant to read a catalog "
                    "for.",
                    sorted(s.name for s in self.specs),
                )
                return

            raise


# ....................... #


def postgres_document_schema_validation_lifecycle_step(
    name: str = "postgres_document_schema_validate",
    *,
    specs: Sequence[PostgresDocumentSchemaSpec],
    uncatalogued: Iterable[str] = (),
) -> LifecycleStep:
    """Build a lifecycle step that validates document read/write/history columns.

    Requires :data:`~forze_postgres.execution.lifecycle.capabilities.POSTGRES_CLIENT_CAPABILITY`,
    runs after the step providing
    :data:`~forze_postgres.execution.lifecycle.capabilities.POSTGRES_MIGRATIONS_CAPABILITY` if
    any, and covers each spec's route, so the runtime does not report it as unvalidated. A step
    built by hand around :class:`PostgresDocumentSchemaValidationHook` sets ``covers`` itself. With
    ``introspector_cache_partition_key`` set and no tenant during startup, validation is skipped
    with a warning naming the routes it leaves unchecked, and the deps module reports every route
    whatever the step covers.

    :param name: Unique step name.
    :param specs: One spec per document to validate — every bound document from
        :func:`postgres_document_schema_specs`, or hand-built with
        :func:`postgres_document_schema_spec_for_binding`.
    :param uncatalogued: Bound routes left out of *specs* because the registry omits them,
        recorded on the hook (see :attr:`PostgresDocumentSchemaValidationHook.uncatalogued`).
    :returns: Lifecycle step with startup hook only.
    """

    return LifecycleStep(
        id=name,
        startup=PostgresDocumentSchemaValidationHook(
            specs=tuple(specs), uncatalogued=tuple(sorted(uncatalogued))
        ),
        requires=(POSTGRES_CLIENT_CAPABILITY,),
        after=(POSTGRES_MIGRATIONS_CAPABILITY,),
        covers=frozenset(postgres_document_target(spec.name) for spec in specs),
    )
