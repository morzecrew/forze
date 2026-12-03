"""Row-level security wiring: the module's settings, the RLS check's rules, the cache refusal."""

from __future__ import annotations

import gc
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest

pytest.importorskip("psycopg")

from pydantic import BaseModel

from forze.application.contracts.authn import AuthnIdentity
from forze.application.contracts.cache import CacheSpec
from forze.application.contracts.document import DocumentSpec
from forze.application.contracts.tenancy import TenantIdentity
from forze.base.exceptions import CoreException
from forze.domain.models import BaseDTO, CreateDocumentCmd, Document, ReadDocument
from forze.testing import context_from_modules
from forze_mock import MockDepsModule, MockQueryParamsRegistry
from forze_mock.execution.configs import MockRouteConfig
from forze_postgres.execution.deps import PostgresDepsModule
from forze_postgres.execution.deps.configs import (
    PostgresDocumentConfig,
    PostgresReadOnlyDocumentConfig,
)
from forze_postgres.execution.deps.keys import PostgresSessionSettingsDepKey
from forze_postgres.execution.deps.session_settings import PostgresSessionSettings
from forze_postgres.kernel.catalog.rls import PostgresRlsCheck, _rls_inactive_rule
from forze_postgres.kernel.client import PostgresClient, RoutedPostgresClient
from forze_postgres.kernel.gateways import PostgresReadGateway
from forze_postgres.kernel.gateways.base import PostgresQualifiedName
from tests.unit._gateway_codec_helpers import codec_for

pytestmark = pytest.mark.unit

# ----------------------- #


class _Note(Document):
    title: str


class _NoteRead(ReadDocument):
    title: str


class _CreateNote(CreateDocumentCmd):
    title: str


class _UpdateNote(BaseDTO):
    title: str | None = None


def _spec(*, cache: bool = False) -> DocumentSpec[Any, Any, Any, Any]:
    return DocumentSpec(
        name="notes",
        read=_NoteRead,
        write={"domain": _Note, "create_cmd": _CreateNote, "update_cmd": _UpdateNote},
        cache=CacheSpec(name="notes") if cache else None,
    )


def _route(**overrides: Any) -> PostgresDocumentConfig:
    values: dict[str, Any] = {
        "read": ("public", "notes"),
        "write": ("public", "notes"),
        "bookkeeping_strategy": "application",
        "rls": True,
    }
    values.update(overrides)
    return PostgresDocumentConfig(**values)


def _module(settings: Any, **routes: PostgresReadOnlyDocumentConfig) -> PostgresDepsModule:
    return PostgresDepsModule(
        client=MagicMock(spec=PostgresClient),
        session_settings=settings,
        rw_documents=routes or {"notes": _route()},
    )


# ....................... #


class TestSessionSettingsWiring:
    def test_an_rls_route_needs_settings(self) -> None:
        with pytest.raises(CoreException, match="notes have row level security"):
            _module({})

    def test_a_read_only_rls_route_needs_settings_too(self) -> None:
        with pytest.raises(CoreException, match="row level security"):
            PostgresDepsModule(
                client=MagicMock(spec=PostgresClient),
                ro_documents={
                    "notes": PostgresReadOnlyDocumentConfig(read=("public", "notes"), rls=True)
                },
            )

    @pytest.mark.parametrize(
        "name", ["tenant", "app.", ".tenant", "app.tenant-id", "1app.x", "app.tenant_id\n"]
    )
    def test_a_name_must_be_a_custom_setting(self, name: str) -> None:
        with pytest.raises(CoreException, match="must be a custom setting"):
            _module({name: "tenant_id"})

    def test_settings_must_be_a_mapping(self) -> None:
        with pytest.raises(CoreException, match="maps setting names to their sources"):
            _module([("app.tenant", "tenant_id")])

    def test_names_are_recorded_lowercased(self) -> None:
        ctx = context_from_modules(_module({"App.Tenant_ID": "tenant_id"}))

        assert dict(ctx.deps.provide(PostgresSessionSettingsDepKey).settings) == {
            "app.tenant_id": "tenant_id"
        }

    def test_two_names_that_differ_only_in_case_are_refused(self) -> None:
        with pytest.raises(CoreException, match="ignore case"):
            _module({"app.tenant": "tenant_id", "APP.TENANT": "principal_id"})

    @pytest.mark.parametrize("source", ["tenant", ["principal_id"], None])
    def test_an_unknown_source_is_refused(self, source: object) -> None:
        with pytest.raises(CoreException, match="must be 'tenant_id', 'principal_id'"):
            _module({"app.tenant": source})

    def test_a_name_under_a_query_parameter_namespace_is_refused(self) -> None:
        with pytest.raises(CoreException, match="query-parameter namespace 'q'"):
            _module(
                {"Q.tenant": "tenant_id"},
                notes=_route(),
                other=_route(rls=False, param_namespace="q"),
            )

    def test_no_settings_bind_no_key(self) -> None:
        deps = PostgresDepsModule(client=MagicMock(spec=PostgresClient))()

        assert not deps.exists(PostgresSessionSettingsDepKey)


# ....................... #


class TestResolution:
    def _resolve(self, settings: Any, **identity: Any) -> dict[str, str]:
        ctx = context_from_modules(_module(settings))

        with ctx.inv_ctx.bind_identity(**identity):
            return ctx.deps.provide(PostgresSessionSettingsDepKey).resolve(ctx)

    def test_every_source(self) -> None:
        tenant, principal = uuid4(), uuid4()
        settings = {
            "app.tenant": "tenant_id",
            "app.user": "principal_id",
            "app.region": lambda _ctx: "eu",
        }

        values = self._resolve(
            settings,
            tenant=TenantIdentity(tenant_id=tenant),
            authn=AuthnIdentity(principal_id=principal),
        )

        assert values == {"app.tenant": str(tenant), "app.user": str(principal), "app.region": "eu"}

    def test_a_missing_value_is_refused_by_name(self) -> None:
        with pytest.raises(CoreException) as refused:
            self._resolve({"app.user": "principal_id"}, tenant=TenantIdentity(tenant_id=uuid4()))

        assert refused.value.code == "postgres_session_value_missing"
        assert "app.user" in refused.value.summary

    def test_a_source_returning_other_than_text_is_refused(self) -> None:
        with pytest.raises(CoreException, match="must return text or None"):
            self._resolve({"app.n": lambda _ctx: 1})


# ....................... #


_ACTIVE = {
    "relkind": "r",
    "relrowsecurity": True,
    "relforcerowsecurity": False,
    "owns": False,
    "has_policy": True,
    "rolsuper": False,
    "rolbypassrls": False,
}


class TestRlsActiveRules:
    def test_an_active_table(self) -> None:
        assert _rls_inactive_rule(_ACTIVE) is None
        assert _rls_inactive_rule({**_ACTIVE, "relkind": "p"}) is None
        assert _rls_inactive_rule({**_ACTIVE, "owns": True, "relforcerowsecurity": True}) is None

    @pytest.mark.parametrize(
        ("change", "rule"),
        [
            pytest.param({"relkind": "v"}, "not a table", id="view"),
            pytest.param({"relrowsecurity": False}, "not enabled", id="disabled"),
            pytest.param({"owns": True}, "not forced", id="owner-unforced"),
            pytest.param({"has_policy": False}, "no policy", id="no-policy"),
            pytest.param({"rolsuper": True}, "bypasses", id="superuser"),
            pytest.param({"rolbypassrls": True}, "bypasses", id="bypassrls"),
        ],
    )
    def test_each_rule(self, change: dict[str, Any], rule: str) -> None:
        assert rule in (_rls_inactive_rule({**_ACTIVE, **change}) or "")

    def test_a_missing_table(self) -> None:
        assert _rls_inactive_rule(None) == "it does not exist"


def _client(cls: type = PostgresClient) -> Any:
    client = MagicMock(spec=cls)
    client.fetch_one = AsyncMock(return_value=_ACTIVE)

    if cls is PostgresClient:
        client.open_count.return_value = 1

    return client


class TestRlsCheckResults:
    async def test_a_result_belongs_to_the_client_that_proved_it(self) -> None:
        check, first, second = PostgresRlsCheck(), _client(), _client()

        await check.ensure(first, "public", "t")
        await check.ensure(first, "public", "t")
        await check.ensure(second, "public", "t")

        assert (first.fetch_one.await_count, second.fetch_one.await_count) == (1, 1)

    async def test_each_table_is_proved_once_per_client(self) -> None:
        check, client = PostgresRlsCheck(), _client()

        for table in ("t", "u", "t", "u"):
            await check.ensure(client, "public", table)

        assert client.fetch_one.await_count == 2

    async def test_a_client_gone_takes_its_results_with_it(self) -> None:
        check, client = PostgresRlsCheck(), _client()
        await check.ensure(client, "public", "t")

        del client
        gc.collect()

        assert check._passed == {}

    async def test_a_routed_client_is_checked_through_its_tenant_client(self) -> None:
        inner, routed = _client(), _client(RoutedPostgresClient)

        @asynccontextmanager
        async def scope() -> AsyncIterator[Any]:
            yield inner

        routed.client_scope = scope
        settings = PostgresSessionSettings({"app.t": "tenant_id"})

        await settings.table_check(routed)(PostgresQualifiedName("public", "t"))

        inner.fetch_one.assert_awaited_once()
        routed.fetch_one.assert_not_awaited()


# ....................... #


class TestCacheUnderRls:
    @pytest.mark.parametrize(
        "settings",
        [
            pytest.param({"app.tenant": "tenant_id"}, id="tenant-only"),
            pytest.param({"app.tenant": "tenant_id", "app.user": "principal_id"}, id="principal"),
        ],
    )
    def test_any_cache_is_refused(self, settings: dict[str, str]) -> None:
        # A hit returns a row keyed by its id alone, with no statement: no policy runs and no
        # setting is resolved, so even tenant-only settings would serve one tenant's row to another.
        ctx = context_from_modules(_module(settings), MockDepsModule())

        with pytest.raises(CoreException) as refused:
            ctx.document.query(_spec(cache=True))

        assert refused.value.code == "postgres_rls_cache_refused"

    def test_a_route_without_rls_keeps_its_cache(self) -> None:
        ctx = context_from_modules(
            _module({"app.tenant": "tenant_id"}, notes=_route(rls=False)), MockDepsModule()
        )

        assert ctx.document.query(_spec(cache=True)) is not None


# ....................... #


class TestTheCheckRunsInTheStatementsScope:
    """A routed client's scope keeps one tenant client for every call nested in it, even after a
    rotation evicts that client, so a check run inside the scope checks the client that runs the
    scope's statements. A check run before the scope would check whichever client was current."""

    def _gateway(self, events: list[str]) -> PostgresReadGateway[_Note]:
        client = MagicMock(spec=PostgresClient)

        @asynccontextmanager
        async def settings(values: Any) -> AsyncIterator[None]:
            events.append("scope")
            yield

        async def fetch_all(*a: Any, **k: Any) -> list[Any]:
            events.append("statement")
            return []

        async def batches(*a: Any, before: Any = None, **k: Any) -> AsyncIterator[list[Any]]:
            events.append("scope")
            if before is not None:
                await before()
            events.append("statement")
            return
            yield  # pragma: no cover - makes this an async generator

        async def check(table: Any) -> None:
            events.append("check")

        client.local_settings = MagicMock(side_effect=settings)
        client.fetch_all = AsyncMock(side_effect=fetch_all)
        client.fetch_all_batched = MagicMock(side_effect=batches)

        intro = MagicMock()
        intro.cache_partition_key = None

        return PostgresReadGateway(
            relation=("public", "notes"),
            client=client,
            model_type=_Note,
            codec=codec_for(_Note),
            introspector=intro,
            tenant_aware=False,
            session_values=lambda: {"app.tenant_id": "t"},
            rls_check=check,
        )

    @staticmethod
    def _checked_in_scope(events: list[str]) -> bool:
        scope, statement = events.index("scope"), events.index("statement")
        return "check" in events[scope:statement]

    async def test_a_read_is_checked_inside_its_settings_scope(self) -> None:
        events: list[str] = []
        await self._gateway(events)._read_all("SELECT 1", [])

        assert self._checked_in_scope(events)

    async def test_a_batched_scan_is_checked_inside_its_scope(self) -> None:
        events: list[str] = []
        async for _ in self._gateway(events)._read_batched("SELECT 1", [], batch_size=10):
            pass

        assert self._checked_in_scope(events)


class TestMockSettingsWiring:
    @pytest.mark.parametrize("source", ["tenant", ["principal_id"], None])
    def test_an_unknown_source_is_refused_at_construction(self, source: object) -> None:
        with pytest.raises(CoreException, match="must be 'tenant_id', 'principal_id'"):
            MockDepsModule(session_settings={"app.tenant": source})  # type: ignore[dict-item]


class TestMockRefusal:
    def _ctx(self, **module: Any) -> Any:
        return context_from_modules(
            MockDepsModule(routes={"notes": MockRouteConfig(rls=True)}, **module)
        )

    def test_an_rls_route_needs_settings(self) -> None:
        with pytest.raises(CoreException, match="notes have row level security"):
            self._ctx()

    async def test_a_missing_value_is_refused_with_the_postgres_code(self) -> None:
        ctx = self._ctx(session_settings={"app.user": "principal_id"})

        with pytest.raises(CoreException) as refused:
            await ctx.document.command(_spec()).create(_CreateNote(title="x"))

        assert refused.value.code == "postgres_session_value_missing"

    async def test_a_source_returning_other_than_text_is_refused(self) -> None:
        ctx = self._ctx(session_settings={"app.n": lambda _ctx: 1})

        with pytest.raises(CoreException, match="must return text or None"):
            await ctx.document.command(_spec()).create(_CreateNote(title="x"))

    async def test_a_parametrized_read_refuses_a_missing_value(self) -> None:
        class Window(BaseModel):
            window: str = "w"

        spec: DocumentSpec[Any, Any, Any, Any] = DocumentSpec(
            name="notes", read=_NoteRead, query_params=Window
        )
        registry = MockQueryParamsRegistry().on("notes", lambda _params, _state: [])
        ctx = self._ctx(session_settings={"app.user": "principal_id"}, query_param_sources=registry)

        with pytest.raises(CoreException) as refused:
            await ctx.document.query(spec).with_parameters(Window()).find_many()

        assert refused.value.code == "postgres_session_value_missing"

    async def test_a_tenant_and_a_callable_source_run(self) -> None:
        ctx = self._ctx(session_settings={"app.t": "tenant_id", "app.n": lambda _ctx: "n"})

        with ctx.inv_ctx.bind_identity(tenant=TenantIdentity(tenant_id=uuid4())):
            note = await ctx.document.command(_spec()).create(_CreateNote(title="x"))
            assert (await ctx.document.query(_spec()).get(note.id)).title == "x"

    async def test_with_every_value_the_call_runs(self) -> None:
        ctx = self._ctx(session_settings={"app.user": "principal_id"})

        with ctx.inv_ctx.bind_identity(authn=AuthnIdentity(principal_id=uuid4())):
            note = await ctx.document.command(_spec()).create(_CreateNote(title="x"))
            assert (await ctx.document.query(_spec()).get(note.id)).title == "x"
