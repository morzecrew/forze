"""Startup schema checks: the framework's own tables by default, and a finding for any document
route no startup step validates."""

from __future__ import annotations

import importlib
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from pydantic import BaseModel

from forze.application.contracts.document import DocumentSpec
from forze.application.contracts.execution import LifecycleStep
from forze.application.contracts.inventory import FrozenSpecRegistry, SpecRegistry, SpecSource
from forze.application.execution import (
    POSTURE_REFUSED,
    Deps,
    ExecutionRuntime,
    ProductionPosture,
    build_runtime,
)
from forze.application.execution import runtime as runtime_module
from forze.application.execution.lifecycle import FrozenLifecyclePlan, LifecyclePlan
from forze.base.exceptions import CoreException, exc
from forze_identity import spec_contributions
from forze_identity.authn.application.specs import (
    api_key_account_spec,
    challenge_spec,
    recovery_code_set_spec,
    totp_credential_spec,
    webauthn_credential_spec,
)
from forze_identity.authz.application.specs import principal_role_binding_spec
from forze_kits.integrations.audit.record import AuditRecord, audit_record_spec
from forze_postgres.execution.deps import PostgresDepsModule
from forze_postgres.execution.deps.configs import (
    PostgresDocumentConfig,
    PostgresReadOnlyDocumentConfig,
)
from forze_postgres.execution.deps.keys import PostgresIntrospectorDepKey
from forze_postgres.execution.lifecycle import (
    POSTGRES_CLIENT_CAPABILITY,
    PostgresDocumentSchemaValidationHook,
    PostgresLifecycleModule,
    postgres_document_schema_specs,
    postgres_lifecycle_step,
)
from forze_postgres.execution.lifecycle.document_schema import FRAMEWORK_DOCUMENT_SCHEMA_STEP
from forze_postgres.kernel.catalog.introspect import PostgresIntrospector, PostgresType
from forze_postgres.kernel.catalog.owned.documents import FRAMEWORK_COLUMNS_SINCE
from forze_postgres.kernel.catalog.validation.validate_schema import (
    PostgresDocumentSchemaSpec,
    validate_postgres_document_schemas,
)
from tests.support.execution_context import context_from_deps

# ----------------------- #


class _Read(BaseModel):
    id: str
    name: str


class _Domain(BaseModel):
    id: str
    name: str
    rev: int = 1


class _Create(BaseModel):
    name: str


_WRITE: Any = {"domain": _Domain, "create_cmd": _Create}


def _config(table: str) -> PostgresDocumentConfig:
    return PostgresDocumentConfig(
        read=("public", table), write=("public", table), bookkeeping_strategy="application"
    )


def _registry() -> FrozenSpecRegistry:
    return (
        SpecRegistry()
        .register(DocumentSpec(name="orders", read=_Read, write=_WRITE))
        .register(DocumentSpec(name="catalog", read=_Read))
        .register(
            DocumentSpec(name="grants", read=_Read, write=_WRITE), source=SpecSource.FRAMEWORK
        )
        .freeze()
    )


def _deps(**kwargs: Any) -> PostgresDepsModule:
    return PostgresDepsModule(
        client=MagicMock(),
        ro_documents={"catalog": PostgresReadOnlyDocumentConfig(read=("public", "catalog"))},
        rw_documents={"orders": _config("orders"), "grants": _config("grants")},
        **kwargs,
    )


def _partitioned() -> PostgresDepsModule:
    return _deps(introspector_cache_partition_key=lambda: None)


class _Settings(BaseModel):
    env: str | None = None


def _plan(*steps: LifecycleStep) -> FrozenLifecyclePlan:
    return LifecyclePlan.from_steps(*steps).freeze()


# The rules the integration page tabulates, one per cause.
_UNVALIDATED = "not validated at startup; wire PostgresLifecycleModule(documents=, specs=)"
_NO_REGISTRY = (
    "not validated at startup: the runtime has no spec registry; wire "
    "PostgresLifecycleModule(documents=, specs=), which reconciles no inventory, with specs "
    "cataloguing every bound route (forze_identity.spec_contributions() for the identity routes, "
    "with second_factors=True or webauthn=True if you bind second-factor or passkey routes)"
)
_PARTITIONED = (
    "not validated at startup: the introspector is partitioned, so only an Exempt accepts it"
)
_PER_REQUEST = (
    "not validated at startup: its relation is resolved per request, so only an Exempt accepts it"
)
_NO_CLIENT = "not validated at startup: no startup step provides postgres.client"


# ....................... #


class TestTheFrameworkStep:
    def test_it_validates_the_framework_routes_after_the_pool(self) -> None:
        (step,) = _deps().lifecycle_steps(_registry(), _plan(_pool()))

        assert step.id == FRAMEWORK_DOCUMENT_SCHEMA_STEP
        assert step.requires == (POSTGRES_CLIENT_CAPABILITY,)
        assert step.covers == frozenset({"postgres_document:grants"})
        assert isinstance(step.startup, PostgresDocumentSchemaValidationHook)
        assert [s.name for s in step.startup.specs] == ["grants"]

    def test_none_without_a_spec_registry(self) -> None:
        assert _deps().lifecycle_steps(None, _plan(_pool())) == ()

    def test_none_behind_a_partitioned_introspector(self) -> None:
        assert _partitioned().lifecycle_steps(_registry(), _plan(_pool())) == ()

    def test_none_when_no_step_provides_the_client(self) -> None:
        assert _deps().lifecycle_steps(_registry(), _plan()) == ()

    def test_none_when_no_framework_route_is_bound(self) -> None:
        deps = PostgresDepsModule(client=MagicMock(), rw_documents={"orders": _config("orders")})

        assert deps.lifecycle_steps(_registry(), _plan(_pool())) == ()


class TestEveryRouteIsExpected:
    @pytest.mark.parametrize(
        ("deps", "specs", "rule"),
        [
            (_deps, _registry, _UNVALIDATED),
            (_deps, lambda: None, _NO_REGISTRY),
            (_partitioned, _registry, _PARTITIONED),
            (_partitioned, lambda: None, _PARTITIONED),
        ],
        ids=["registry", "no-registry", "partitioned", "partitioned-no-registry"],
    )
    def test_one_finding_per_route_naming_the_cause(self, deps: Any, specs: Any, rule: str) -> None:
        findings = deps().startup_expectations(specs(), _plan(_pool()))

        assert [(f.source, f.target, f.rule) for f in findings] == [
            ("forze_postgres", f"postgres_document:{route}", rule)
            for route in ("catalog", "grants", "orders")
        ]

    def test_production_refuses_the_application_routes_the_runtime_leaves_unchecked(self) -> None:
        posture = ProductionPosture(settings=_Settings(env="prod"), environment="env")

        with pytest.raises(CoreException) as caught:
            build_runtime(
                _deps(),
                lifecycle_steps=_pool(),
                specs=_registry(),
                posture=posture,
            )

        assert caught.value.code == POSTURE_REFUSED
        assert [f["target"] for f in caught.value.details["findings"]] == [  # type: ignore[index]
            "postgres_document:catalog",
            "postgres_document:orders",
        ]

    @pytest.mark.parametrize(
        ("deps", "specs", "rule"),
        [(_deps, lambda: None, _NO_REGISTRY), (_partitioned, _registry, _PARTITIONED)],
        ids=["no-registry", "partitioned"],
    )
    def test_without_a_framework_step_the_framework_routes_are_refused_too(
        self, deps: Any, specs: Any, rule: str
    ) -> None:
        posture = ProductionPosture(settings=_Settings(env="prod"), environment="env")

        with pytest.raises(CoreException) as caught:
            build_runtime(deps(), lifecycle_steps=_pool(), specs=specs(), posture=posture)

        assert [f["rule"] for f in caught.value.details["findings"]] == [rule] * 3  # type: ignore[index]

    def test_the_refusal_names_both_fixes(self) -> None:
        with pytest.raises(CoreException) as caught:
            build_runtime(
                _deps(), lifecycle_steps=_pool(), specs=_registry(), posture=_production()
            )

        assert (
            "postgres_document:orders: not validated at startup; wire PostgresLifecycleModule(documents=, specs=)"
            in caught.value.summary
        )
        assert "Exempt(target=" in caught.value.summary

    def test_a_route_on_a_per_request_relation_names_why_only_an_exemption_accepts_it(
        self,
    ) -> None:
        def per_tenant(tenant_id: object) -> tuple[str, str]:
            return ("public", f"orders_{tenant_id}")

        registry = SpecRegistry().register(DocumentSpec(name="orders", read=_Read, write=_WRITE))
        deps = PostgresDepsModule(
            client=MagicMock(),
            rw_documents={
                "orders": PostgresDocumentConfig(
                    read=per_tenant, write=per_tenant, bookkeeping_strategy="application"
                )
            },
        )

        with pytest.raises(CoreException) as caught:
            build_runtime(
                deps,
                lifecycle_modules=PostgresLifecycleModule(
                    client=deps.client, dsn="postgresql://x", documents=deps, specs=registry
                ),
                specs=registry,
                posture=_production(),
            )

        assert caught.value.details["findings"] == [  # type: ignore[index]
            {"source": "forze_postgres", "target": "postgres_document:orders", "rule": _PER_REQUEST}
        ]

    def test_a_step_claiming_a_per_request_route_does_not_accept_it(self) -> None:
        def per_tenant(tenant_id: object) -> tuple[str, str]:
            return ("public", f"orders_{tenant_id}")

        registry = SpecRegistry().register(DocumentSpec(name="orders", read=_Read))
        deps = PostgresDepsModule(
            client=MagicMock(),
            ro_documents={"orders": PostgresReadOnlyDocumentConfig(read=per_tenant)},
        )
        claims = LifecycleStep(id="by-hand", covers=frozenset({"postgres_document:orders"}))

        with pytest.raises(CoreException) as caught:
            build_runtime(
                deps, lifecycle_steps=(_pool(), claims), specs=registry, posture=_production()
            )

        assert caught.value.details["findings"] == [  # type: ignore[index]
            {"source": "forze_postgres", "target": "postgres_document:orders", "rule": _PER_REQUEST}
        ]


def _pool() -> LifecycleStep:
    return LifecycleStep(id="pool", provides=(POSTGRES_CLIENT_CAPABILITY,))


def _production() -> ProductionPosture:
    return ProductionPosture(settings=_Settings(env="prod"), environment="env")


class TestAClientOpenedOutsideThePlan:
    def test_the_runtime_builds_and_names_why_the_framework_routes_are_unchecked(self) -> None:
        runtime = build_runtime(_deps(), specs=_registry())

        assert FRAMEWORK_DOCUMENT_SCHEMA_STEP not in runtime.lifecycle.graph.steps
        rules = {f.target: f.rule for f in runtime.scope_deps.posture_findings}
        assert rules["postgres_document:grants"] == _NO_CLIENT

    def test_production_refuses_it(self) -> None:
        with pytest.raises(CoreException) as caught:
            build_runtime(_deps(), specs=_registry(), posture=_production())

        findings = caught.value.details["findings"]  # type: ignore[index]
        assert {
            "source": "forze_postgres",
            "target": "postgres_document:grants",
            "rule": _NO_CLIENT,
        } in findings


def _identity_deps(*specs: Any) -> PostgresDepsModule:
    routes = [str(spec.name) for spec in specs or (principal_role_binding_spec,)]

    return PostgresDepsModule(
        client=MagicMock(), rw_documents={route: _config(route) for route in routes}
    )


# The identity routes spec_contributions() catalogues only behind a flag.
_OPT_IN = (challenge_spec, totp_credential_spec, recovery_code_set_spec, webauthn_credential_spec)


class TestAnIdentityRouteWithoutASpecRegistry:
    def test_it_goes_unchecked_and_the_warning_names_the_fix(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        spy = MagicMock()
        monkeypatch.setattr(runtime_module, "logger", spy)

        runtime = build_runtime(
            _identity_deps(), lifecycle_steps=postgres_lifecycle_step(dsn="postgresql://x")
        )

        assert FRAMEWORK_DOCUMENT_SCHEMA_STEP not in runtime.lifecycle.graph.steps
        spy.warning.assert_called_once()
        warned = spy.warning.call_args.args[2]
        assert warned == f"  - postgres_document:authz_principal_role_bindings: {_NO_REGISTRY}"
        assert "PostgresLifecycleModule(documents=, specs=)" in warned
        assert "forze_identity.spec_contributions()" in warned
        assert "second_factors=True" in warned
        assert "webauthn=True" in warned

    def test_the_fix_without_the_opt_in_flags_is_refused_over_their_routes(self) -> None:
        deps = _identity_deps(principal_role_binding_spec, *_OPT_IN)

        with pytest.raises(CoreException) as caught:
            build_runtime(
                deps,
                lifecycle_modules=PostgresLifecycleModule(
                    client=deps.client,
                    dsn="postgresql://x",
                    documents=deps,
                    specs=spec_contributions(),
                ),
            )

        assert caught.value.code == "postgres_schema_spec_uncatalogued"
        assert caught.value.details["routes"] == sorted(str(s.name) for s in _OPT_IN)  # type: ignore[index]

    @pytest.mark.parametrize(
        ("specs", "flags"),
        [
            ((principal_role_binding_spec,), {}),
            ((principal_role_binding_spec, *_OPT_IN), {"second_factors": True, "webauthn": True}),
        ],
        ids=["default", "opt-in"],
    )
    def test_the_fix_it_names_checks_it_without_an_inventory(
        self, specs: tuple[Any, ...], flags: dict[str, bool]
    ) -> None:
        deps = _identity_deps(*specs)

        runtime = build_runtime(
            deps,
            lifecycle_modules=PostgresLifecycleModule(
                client=deps.client,
                dsn="postgresql://x",
                documents=deps,
                specs=spec_contributions(**flags),
            ),
            posture=_production(),
        )

        assert runtime.spec_registry is None
        assert runtime.lifecycle.graph.steps["postgres_document_schema_validate"].covers == {
            f"postgres_document:{spec.name}" for spec in specs
        }


class TestOneCheckAfterTheMigrations:
    def test_documents_with_specs_checks_every_route_in_one_step(self) -> None:
        deps = _deps()

        runtime = build_runtime(
            deps,
            lifecycle_modules=PostgresLifecycleModule(
                client=deps.client, dsn="postgresql://x", documents=deps, specs=_registry()
            ),
            specs=_registry(),
            posture=_production(),
        )

        steps = runtime.lifecycle.graph.steps
        assert FRAMEWORK_DOCUMENT_SCHEMA_STEP not in steps
        assert steps["postgres_document_schema_validate"].covers == frozenset(
            f"postgres_document:{route}" for route in ("catalog", "grants", "orders")
        )

    async def test_one_boot_names_a_drifted_framework_table_and_an_application_one(self) -> None:
        deps = _deps()
        module = PostgresLifecycleModule(
            client=deps.client, dsn="postgresql://x", documents=deps, specs=_registry()
        )
        (schema,) = (step for step in module() if step.id == "postgres_document_schema_validate")
        text = PostgresType(base="text", is_array=False, not_null=True)
        intro = MagicMock(spec=PostgresIntrospector)
        intro.get_column_types = AsyncMock(return_value={"id": text})
        ctx = context_from_deps(Deps.plain({PostgresIntrospectorDepKey: intro}))

        with pytest.raises(CoreException) as caught:
            await schema.startup(ctx)  # type: ignore[misc]

        assert caught.value.code == "postgres_schema_documents_refused"
        assert "'grants read'" in caught.value.summary
        assert "'orders read'" in caught.value.summary

    @pytest.mark.parametrize("wiring", ["framework", "documents"])
    def test_the_check_runs_after_the_step_that_migrates(self, wiring: str) -> None:
        deps = _deps()
        modules: Any = (
            PostgresLifecycleModule(
                client=deps.client, dsn="postgresql://x", documents=deps, specs=_registry()
            )
            if wiring == "documents"
            else ()
        )
        pool = () if wiring == "documents" else (_pool(),)
        # Spelled out, so this fails on a check that ignores the step for want of a constant.
        migrate = LifecycleStep(
            id="migrate", requires=(POSTGRES_CLIENT_CAPABILITY,), provides=("postgres.migrations",)
        )

        runtime = build_runtime(
            deps,
            lifecycle_steps=[*pool, migrate],
            lifecycle_modules=modules,
            lifecycle_concurrent=True,
            specs=_registry(),
        )

        check = (
            "postgres_document_schema_validate"
            if wiring == "documents"
            else FRAMEWORK_DOCUMENT_SCHEMA_STEP
        )
        wave_of = {step: i for i, wave in enumerate(runtime.lifecycle.graph.waves) for step in wave}
        assert wave_of["migrate"] < wave_of[check]

    @pytest.mark.parametrize("step", ["warmup", "owned"])
    def test_a_step_that_reads_the_catalog_runs_after_the_step_that_migrates(
        self, step: str
    ) -> None:
        from forze_postgres.execution.lifecycle import (
            postgres_catalog_warmup_lifecycle_step,
            postgres_owned_schema_validation_lifecycle_step,
        )

        reader = (
            postgres_catalog_warmup_lifecycle_step(searches={})
            if step == "warmup"
            else postgres_owned_schema_validation_lifecycle_step(relations=())
        )
        migrate = LifecycleStep(
            id="migrate", requires=(POSTGRES_CLIENT_CAPABILITY,), provides=("postgres.migrations",)
        )

        runtime = build_runtime(
            _deps(),
            lifecycle_steps=[_pool(), migrate, reader],
            lifecycle_concurrent=True,
        )

        wave_of = {s: i for i, wave in enumerate(runtime.lifecycle.graph.waves) for s in wave}
        assert wave_of["migrate"] < wave_of[reader.id]

    def test_the_migrations_capability_is_the_one_a_migration_step_provides(self) -> None:
        from forze_postgres.execution.lifecycle import POSTGRES_MIGRATIONS_CAPABILITY

        assert POSTGRES_MIGRATIONS_CAPABILITY == "postgres.migrations"

    def test_a_runtime_built_from_another_runtimes_plan_adds_no_second_check(self) -> None:
        runtime = build_runtime(_deps(), lifecycle_steps=_pool(), specs=_registry())

        rebuilt = ExecutionRuntime(
            deps=runtime.deps, lifecycle=runtime.lifecycle, spec_registry=runtime.spec_registry
        )

        assert list(rebuilt.lifecycle.graph.steps) == list(runtime.lifecycle.graph.steps)


class TestAPartitionedIntrospector:
    def test_documents_with_specs_builds_a_step_covering_nothing(self) -> None:
        module = PostgresLifecycleModule(
            client=MagicMock(), dsn="postgresql://x", documents=_partitioned(), specs=_registry()
        )

        steps = {step.id: step for step in module()}

        assert steps["postgres_document_schema_validate"].covers == frozenset()

    @pytest.mark.parametrize("wiring", ["documents", "schema_specs"])
    def test_production_refuses_every_route_whatever_a_step_claims(self, wiring: str) -> None:
        deps = _partitioned()
        kwargs: dict[str, Any] = (
            {"documents": deps, "specs": _registry()}
            if wiring == "documents"
            else {"schema_specs": postgres_document_schema_specs(_registry(), deps)}
        )

        with pytest.raises(CoreException) as caught:
            build_runtime(
                deps,
                lifecycle_modules=PostgresLifecycleModule(
                    client=deps.client, dsn="postgresql://x", **kwargs
                ),
                specs=_registry(),
                posture=_production(),
            )

        assert [(f["target"], f["rule"]) for f in caught.value.details["findings"]] == [  # type: ignore[index]
            (f"postgres_document:{route}", _PARTITIONED)
            for route in ("catalog", "grants", "orders")
        ]


class TestOneArgumentWiring:
    def test_documents_with_specs_validates_every_bound_route(self) -> None:
        module = PostgresLifecycleModule(
            client=MagicMock(), dsn="postgresql://x", documents=_deps(), specs=_registry()
        )

        steps = {step.id: step for step in module()}
        schema = steps["postgres_document_schema_validate"]

        assert schema.covers == frozenset(
            f"postgres_document:{route}" for route in ("catalog", "grants", "orders")
        )

    def test_an_unfrozen_registry_is_accepted(self) -> None:
        registry = SpecRegistry().register(DocumentSpec(name="orders", read=_Read, write=_WRITE))
        deps = PostgresDepsModule(client=MagicMock(), rw_documents={"orders": _config("orders")})

        module = PostgresLifecycleModule(
            client=MagicMock(), dsn="postgresql://x", documents=deps, specs=registry
        )

        assert any(step.covers == {"postgres_document:orders"} for step in module())

    def test_with_schema_specs_too_it_is_refused(self) -> None:
        spec = PostgresDocumentSchemaSpec(name="orders", read_model=_Read, read_relation=("p", "o"))

        with pytest.raises(CoreException) as caught:
            PostgresLifecycleModule(
                client=MagicMock(),
                dsn="postgresql://x",
                documents=_deps(),
                specs=_registry(),
                schema_specs=(spec,),
            )

        assert caught.value.code == "postgres_document_schema_wiring"

    @pytest.mark.parametrize("given", ["documents", "specs"])
    def test_one_without_the_other_is_refused(self, given: str) -> None:
        kwargs: dict[str, Any] = {"documents": _deps(), "specs": _registry()}

        with pytest.raises(CoreException) as caught:
            PostgresLifecycleModule(
                client=MagicMock(), dsn="postgresql://x", **{given: kwargs[given]}
            )

        assert caught.value.code == "postgres_document_schema_wiring"


def _columns_since(spec: Any, source: SpecSource = SpecSource.FRAMEWORK) -> dict[str, str]:
    registry = SpecRegistry().register(spec, source=source).freeze()
    deps = PostgresDepsModule(client=MagicMock(), rw_documents={str(spec.name): _config("t")})
    (schema_spec,) = postgres_document_schema_specs(registry, deps)
    return dict(schema_spec.columns_since)


class TestTheReleaseAFrameworkColumnArrivedIn:
    def test_each_entry_names_columns_of_an_importable_read_model(self) -> None:
        # Keyed by the read model's import path, since forze_postgres cannot import the models.
        for path, since in FRAMEWORK_COLUMNS_SINCE.items():
            module, _, name = path.rpartition(".")
            model = getattr(importlib.import_module(module), name)

            assert set(since) <= set(model.model_fields), path

    @pytest.mark.parametrize(
        ("spec", "since"),
        [
            (principal_role_binding_spec, {"scope_tenant_id": "0.25.0"}),
            (
                api_key_account_spec,
                {"actor_principal_id": "0.4.0", "hint": "0.4.0", "label": "0.4.0"},
            ),
            (
                audit_record_spec(),
                {
                    "actor_ids": "0.10.0",
                    "correlation_id": "0.25.0",
                    "execution_id": "0.25.0",
                    "surface": "0.25.0",
                },
            ),
        ],
        ids=["role-bindings", "api-keys", "audit"],
    )
    def test_a_spec_on_a_forze_model_carries_it(self, spec: Any, since: dict[str, str]) -> None:
        assert _columns_since(spec) == since

    def test_whatever_the_spec_is_named_or_catalogued_as(self) -> None:
        renamed = audit_record_spec(name="trail")

        assert _columns_since(renamed, SpecSource.AUTHOR)["surface"] == "0.25.0"

    def test_a_subclass_of_a_forze_model_inherits_it(self) -> None:
        class _Audit(AuditRecord):
            region: str | None = None

        audit = audit_record_spec()
        spec = DocumentSpec(name="trail", read=_Audit, write=audit.write)

        assert _columns_since(spec) == _columns_since(audit)

    def test_an_application_model_carries_none(self) -> None:
        assert _columns_since(DocumentSpec(name="orders", read=_Read, write=_WRITE)) == {}

    async def test_a_refusal_over_a_missing_column_names_its_release(self) -> None:
        text = PostgresType(base="text", is_array=False, not_null=True)
        intro = MagicMock(spec=PostgresIntrospector)
        intro.get_column_types = AsyncMock(return_value={"id": text})
        spec = PostgresDocumentSchemaSpec(
            name="d",
            read_model=_Read,
            read_relation=("public", "t"),
            columns_since={"name": "9.1.0"},
        )

        with pytest.raises(CoreException) as caught:
            await validate_postgres_document_schemas(intro, [spec])

        assert "name was added in forze 9.1.0" in caught.value.summary
        assert caught.value.details["added_in"] == {"name": "9.1.0"}  # type: ignore[index]

    async def test_columns_one_release_added_are_named_together(self) -> None:
        intro = MagicMock(spec=PostgresIntrospector)
        intro.get_column_types = AsyncMock(return_value={})
        spec = PostgresDocumentSchemaSpec(
            name="d",
            read_model=_Read,
            read_relation=("public", "t"),
            columns_since={"id": "9.0.0", "name": "9.0.0"},
        )

        with pytest.raises(CoreException) as caught:
            await validate_postgres_document_schemas(intro, [spec])

        assert caught.value.summary.endswith(
            "id, name were added in forze 9.0.0; see that release's upgrade notes."
        )


async def test_a_skip_on_a_partitioned_introspector_warns_naming_the_routes() -> None:
    intro = MagicMock()
    intro.get_column_types = AsyncMock(
        side_effect=exc.internal("x", code="introspection_partition_required"),
    )
    ctx = context_from_deps(Deps.plain({PostgresIntrospectorDepKey: intro}))
    hook = PostgresDocumentSchemaValidationHook(
        specs=tuple(
            PostgresDocumentSchemaSpec(name=name, read_model=_Read, read_relation=("public", name))
            for name in ("b", "a")
        ),
    )

    with patch("forze_postgres.execution.lifecycle.document_schema.logger") as log:
        await hook(ctx)

    log.warning.assert_called_once()
    assert log.warning.call_args.args[1] == ["a", "b"]
