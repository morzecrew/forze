"""Document routes with row-level security, as a role the policies bind.

The route is not ``tenant_aware``, so no ``WHERE tenant_id`` predicate stands in for the
policies: every row a test sees or misses is the database's decision, made on the settings the
route carried. The policies read ``NULLIF(current_setting(name, true), '')``, so a statement that
arrives without them sees and changes nothing — which is why each test asserts what the owner
*can* do, not only what another tenant cannot.
"""

from __future__ import annotations

import asyncio
import secrets
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any
from uuid import UUID, uuid4

import pytest
import pytest_asyncio

from forze.application.contracts.authn import AuthnIdentity
from forze.application.contracts.document import DocumentSpec, UpsertItem
from forze.application.contracts.guarantees import SerializedBy
from forze.application.contracts.tenancy import TenantIdentity
from forze.application.execution import ExecutionContext
from forze.base.exceptions import CoreException, ExceptionKind
from forze.domain.models import BaseDTO, CreateDocumentCmd, Document, ReadDocument
from forze.testing import context_from_modules
from forze_postgres.execution.deps import PostgresDepsModule
from forze_postgres.execution.deps.configs import PostgresDocumentConfig
from forze_postgres.kernel.catalog.rls import PostgresRlsCheck
from forze_postgres.kernel.client.client import PostgresClient
from forze_postgres.kernel.client.value_objects import PostgresConfig

pytestmark = pytest.mark.integration

# ----------------------- #

_SETTINGS = {"app.tenant_id": "tenant_id", "app.user_id": "principal_id"}
_ALICE, _BOB = uuid4(), uuid4()


class _Note(Document):
    title: str


class _NoteRead(ReadDocument):
    title: str


class _CreateNote(CreateDocumentCmd):
    title: str


class _UpdateNote(BaseDTO):
    title: str | None = None


_SPEC = DocumentSpec(
    name="notes",
    read=_NoteRead,
    write={"domain": _Note, "create_cmd": _CreateNote, "update_cmd": _UpdateNote},
)
_HELD = DocumentSpec(
    name="notes",
    read=_NoteRead,
    write={"domain": _Note, "create_cmd": _CreateNote, "update_cmd": _UpdateNote},
    guarantees=(SerializedBy(key=("title",)),),
)


def _dsn(container: Any, user: str | None = None, password: str | None = None) -> str:
    host = container.get_container_host_ip()
    port = container.get_exposed_port(5432)
    user = user or container.username
    password = password or container.password

    return f"postgresql://{user}:{password}@{host}:{port}/{container.dbname}"


async def _table(admin: PostgresClient, *, rls: bool, policies: bool) -> str:
    table = f"rls_notes_{uuid4().hex[:12]}"
    await admin.execute(
        f"""
        CREATE TABLE public.{table} (
            id uuid PRIMARY KEY,
            rev integer NOT NULL,
            created_at timestamptz NOT NULL,
            last_update_at timestamptz NOT NULL,
            title text NOT NULL,
            tenant_id uuid NOT NULL DEFAULT current_setting('app.tenant_id')::uuid,
            owner_id uuid NOT NULL DEFAULT current_setting('app.user_id')::uuid
        )
        """
    )

    if rls:
        await admin.execute(f"ALTER TABLE public.{table} ENABLE ROW LEVEL SECURITY")

    if policies:
        await admin.execute(
            f"""
            CREATE POLICY by_tenant ON public.{table}
                USING (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid);
            CREATE POLICY by_owner ON public.{table} AS RESTRICTIVE
                USING (owner_id = NULLIF(current_setting('app.user_id', true), '')::uuid);
            """
        )

    return table


@pytest_asyncio.fixture(params=[True, False], ids=["lazy", "eager"])
async def app_role(
    request: pytest.FixtureRequest, postgres_container: Any, pg_client: PostgresClient
) -> AsyncIterator[Any]:
    """A login role that does not bypass RLS, a client for it with lazy or eager transactions,
    and a factory for tables it can use (and, when asked, owns)."""

    role, password = f"rls_app_{uuid4().hex[:8]}", secrets.token_hex(12)
    await pg_client.execute(
        f"CREATE ROLE {role} LOGIN PASSWORD '{password}' NOSUPERUSER NOBYPASSRLS;"
        f"GRANT USAGE ON SCHEMA public TO {role};"
    )
    client = PostgresClient()
    await client.initialize(
        dsn=_dsn(postgres_container, role, password),
        config=PostgresConfig(min_size=1, max_size=3, lazy_transaction=request.param),
    )
    tables: list[str] = []

    async def table(
        *, rls: bool = True, policies: bool = True, owned: bool = False, forced: bool = False
    ) -> str:
        name = await _table(pg_client, rls=rls, policies=policies)
        await pg_client.execute(f"GRANT SELECT, INSERT, UPDATE, DELETE ON public.{name} TO {role}")

        if owned:
            await pg_client.execute(f"ALTER TABLE public.{name} OWNER TO {role}")

        if forced:
            await pg_client.execute(f"ALTER TABLE public.{name} FORCE ROW LEVEL SECURITY")

        tables.append(name)
        return name

    yield client, table

    await client.close()

    for name in tables:
        await pg_client.execute(f"DROP TABLE public.{name}")

    await pg_client.execute(f"DROP OWNED BY {role}; DROP ROLE {role}")


def _ctx(client: PostgresClient, table: str) -> ExecutionContext:
    return context_from_modules(
        PostgresDepsModule(
            client=client,
            session_settings=_SETTINGS,
            rw_documents={
                "notes": PostgresDocumentConfig(
                    read=("public", table),
                    write=("public", table),
                    bookkeeping_strategy="application",
                    rls=True,
                )
            },
            tx={"main"},
        )
    )


def _as(ctx: ExecutionContext, tenant: UUID, principal: UUID = _ALICE) -> Any:
    return ctx.inv_ctx.bind_identity(
        tenant=TenantIdentity(tenant_id=tenant), authn=AuthnIdentity(principal_id=principal)
    )


async def _titles(ctx: ExecutionContext) -> list[str]:
    page = await ctx.document.query(_SPEC).find_many(sorts={"title": "asc"})
    return [hit.title for hit in page.hits]


async def _rows(admin: PostgresClient, table: str) -> int:
    return await admin.fetch_value(f"SELECT count(*) FROM public.{table}")


# ....................... #


class TestStatementsCarryTheSettings:
    async def test_each_tenant_sees_only_its_rows(self, app_role: Any) -> None:
        client, table = app_role
        ctx, a, b = _ctx(client, await table()), uuid4(), uuid4()

        with _as(ctx, a):
            await ctx.document.command(_SPEC).create(_CreateNote(title="a"))

        with _as(ctx, b):
            await ctx.document.command(_SPEC).create(_CreateNote(title="b"))
            assert await _titles(ctx) == ["b"]

        with _as(ctx, a):
            assert await _titles(ctx) == ["a"]

    async def test_a_policy_on_the_principal_limits_rows_within_a_tenant(
        self, app_role: Any
    ) -> None:
        client, table = app_role
        ctx, tenant = _ctx(client, await table()), uuid4()

        with _as(ctx, tenant, _ALICE):
            await ctx.document.command(_SPEC).create(_CreateNote(title="alice's"))

        with _as(ctx, tenant, _BOB):
            assert await _titles(ctx) == []

    async def test_inside_a_caller_transaction(self, app_role: Any) -> None:
        client, table = app_role
        ctx, tenant = _ctx(client, await table()), uuid4()

        with _as(ctx, tenant):
            async with ctx.tx_ctx.scope("main"):
                await ctx.document.command(_SPEC).create(_CreateNote(title="in tx"))
                assert await _titles(ctx) == ["in tx"]

    async def test_a_plain_kill_deletes_the_owners_row(
        self, app_role: Any, pg_client: PostgresClient
    ) -> None:
        client, table = app_role
        ctx = _ctx(client, name := await table())

        with _as(ctx, uuid4()):
            note = await ctx.document.command(_SPEC).create(_CreateNote(title="gone"))
            await ctx.document.command(_SPEC).kill(note.id)

        assert await _rows(pg_client, name) == 0

    async def test_a_deferred_reference_refuses_a_kill_as_a_conflict(
        self, app_role: Any, pg_client: PostgresClient
    ) -> None:
        client, table = app_role
        ctx, tenant = _ctx(client, name := await table()), uuid4()
        refs = f"rls_refs_{uuid4().hex[:12]}"

        with _as(ctx, tenant):
            note = await ctx.document.command(_SPEC).create(_CreateNote(title="cited"))

        # A NO ACTION key checked at commit, which the route's settings transaction holds.
        await pg_client.execute(
            f"CREATE TABLE public.{refs} (note_id uuid REFERENCES public.{name} (id) "
            "DEFERRABLE INITIALLY DEFERRED)"
        )

        try:
            await pg_client.execute(f"INSERT INTO public.{refs} VALUES ('{note.id}')")

            for kill in (
                lambda: ctx.document.command(_SPEC).kill(note.id),
                lambda: ctx.document.command(_SPEC).kill_many([note.id]),
            ):
                with _as(ctx, tenant), pytest.raises(CoreException) as caught:
                    await kill()

                assert caught.value.kind is ExceptionKind.CONFLICT
                assert await _rows(pg_client, name) == 1
        finally:
            await pg_client.execute(f"DROP TABLE public.{refs}")

    async def test_another_tenant_cannot_kill_it(
        self, app_role: Any, pg_client: PostgresClient
    ) -> None:
        client, table = app_role
        ctx = _ctx(client, name := await table())

        with _as(ctx, uuid4()):
            note = await ctx.document.command(_SPEC).create(_CreateNote(title="kept"))

        with _as(ctx, uuid4()), pytest.raises(CoreException):
            await ctx.document.command(_SPEC).kill(note.id)

        assert await _rows(pg_client, name) == 1

    async def test_a_hold_carries_them_in_a_transaction_that_set_none(self, app_role: Any) -> None:
        client, table = app_role
        ctx, tenant = _ctx(client, await table()), uuid4()

        with _as(ctx, tenant):
            async with client.transaction():
                await ctx.document.command(_HELD).hold({"title": "a"})
                carried = await client.fetch_value("SELECT current_setting('app.tenant_id', true)")

        assert carried == str(tenant)

    async def test_a_batched_read(self, app_role: Any) -> None:
        client, table = app_role
        ctx = _ctx(client, await table())

        with _as(ctx, uuid4()):
            await ctx.document.command(_SPEC).create_many(
                [_CreateNote(title=str(i)) for i in range(3)]
            )
            gateway = ctx.document.query(_SPEC).read_gw  # type: ignore[attr-defined]
            chunks = [chunk async for chunk in gateway.find_many_chunked(fetch_batch_size=2)]

        assert sum(len(chunk) for chunk in chunks) == 3

    async def test_a_batched_read_sets_them_before_every_fetch(self, app_role: Any) -> None:
        client, table = app_role
        ctx, tenant, other = _ctx(client, await table()), uuid4(), uuid4()

        for owner, prefix in ((tenant, "mine"), (other, "other")):
            with _as(ctx, owner):
                await ctx.document.command(_SPEC).create_many(
                    [_CreateNote(title=f"{prefix}{i}") for i in range(4)]
                )

        with _as(ctx, tenant):
            gateway = ctx.document.query(_SPEC).read_gw  # type: ignore[attr-defined]
            titles: list[str] = []

            async with ctx.tx_ctx.scope("main"):
                async for chunk in gateway.find_many_chunked(fetch_batch_size=2):
                    titles += [row.title for row in chunk]
                    await client.execute(
                        "SELECT set_config('app.tenant_id', %s, true)", [str(other)]
                    )

        assert sorted(titles) == [f"mine{i}" for i in range(4)]

    async def test_stopping_a_batched_read_early_leaves_no_transaction(
        self, app_role: Any
    ) -> None:
        client, table = app_role
        ctx = _ctx(client, await table())

        with _as(ctx, uuid4()):
            await ctx.document.command(_SPEC).create_many(
                [_CreateNote(title=str(i)) for i in range(3)]
            )
            gateway = ctx.document.query(_SPEC).read_gw  # type: ignore[attr-defined]

            async for _chunk in gateway.find_many_chunked(fetch_batch_size=1):
                break

            assert not client.is_in_transaction()
            assert len(await _titles(ctx)) == 3

    async def test_update_and_kill_many(self, app_role: Any) -> None:
        client, table = app_role
        ctx = _ctx(client, await table())

        with _as(ctx, uuid4()):
            command = ctx.document.command(_SPEC)
            first, second = await command.create_many(
                [_CreateNote(title="a"), _CreateNote(title="b")]
            )
            await command.update(first.id, first.rev, _UpdateNote(title="c"))
            assert await _titles(ctx) == ["b", "c"]

            await command.kill_many([first.id, second.id])
            assert await _titles(ctx) == []

    async def test_a_set_based_upsert(self, app_role: Any) -> None:
        client, table = app_role
        ctx = _ctx(client, await table())
        item = UpsertItem(
            id=uuid4(), create=_CreateNote(title="before"), update=_UpdateNote(title="after")
        )

        with _as(ctx, uuid4()):
            command = ctx.document.command(_SPEC)
            await command.upsert_many([item], return_new=False, set_based=True)
            assert await _titles(ctx) == ["before"]
            await command.upsert_many([item], return_new=False, set_based=True)
            assert await _titles(ctx) == ["after"]


# ....................... #


class TestOneTransactionOneIdentity:
    async def test_another_tenant_in_the_same_transaction_is_refused(
        self, app_role: Any
    ) -> None:
        client, table = app_role
        ctx = _ctx(client, await table())

        with _as(ctx, uuid4()):
            async with ctx.tx_ctx.scope("main"):
                await _titles(ctx)

                with _as(ctx, uuid4()), pytest.raises(CoreException) as refused:
                    await _titles(ctx)

        assert refused.value.code == "postgres_session_settings_changed"

    async def test_raw_set_config_between_statements_changes_nothing(
        self, app_role: Any
    ) -> None:
        client, table = app_role
        ctx, tenant, other = _ctx(client, await table()), uuid4(), uuid4()

        with _as(ctx, other):
            await ctx.document.command(_SPEC).create(_CreateNote(title="other"))

        with _as(ctx, tenant):
            await ctx.document.command(_SPEC).create(_CreateNote(title="mine"))

            async with ctx.tx_ctx.scope("main"):
                assert await _titles(ctx) == ["mine"]
                await client.execute(
                    "SELECT set_config('app.tenant_id', %s, true)", [str(other)]
                )
                assert await _titles(ctx) == ["mine"]

    async def test_a_rolled_back_savepoint_takes_nothing_the_next_statement_needs(
        self, app_role: Any
    ) -> None:
        client, table = app_role
        ctx = _ctx(client, await table())

        with _as(ctx, uuid4()):
            await ctx.document.command(_SPEC).create(_CreateNote(title="mine"))

            # The client's own transactions: a transaction manager would set the values at the
            # root, outside the savepoint, and the rollback would leave them.
            async with client.transaction():
                with pytest.raises(RuntimeError):
                    async with client.transaction():
                        assert await _titles(ctx) == ["mine"]
                        raise RuntimeError

                assert await _titles(ctx) == ["mine"]


# ....................... #


class TestTheTransactionManagerCarriesTheSettings:
    async def test_raw_sql_in_a_transaction_sees_them(self, app_role: Any) -> None:
        client, table = app_role
        ctx, tenant = _ctx(client, await table()), uuid4()

        with _as(ctx, tenant):
            async with ctx.tx_ctx.scope("main"):
                seen = await client.fetch_value("SELECT current_setting('app.tenant_id', true)")

        assert seen == str(tenant)

    async def test_a_value_it_cannot_resolve_is_skipped(self, app_role: Any) -> None:
        client, table = app_role
        ctx, tenant = _ctx(client, await table()), uuid4()

        with ctx.inv_ctx.bind_identity(tenant=TenantIdentity(tenant_id=tenant)):
            async with ctx.tx_ctx.scope("main"):
                seen = await client.fetch_all(
                    "SELECT current_setting('app.tenant_id', true) AS tenant, "
                    # A pooled connection that once set it reads '' rather than NULL.
                    "NULLIF(current_setting('app.user_id', true), '') AS principal"
                )

        assert seen == [{"tenant": str(tenant), "principal": None}]


# ....................... #


class TestClientScope:
    async def test_a_batched_scan_in_the_scope_carries_them(self, pg_client: PostgresClient) -> None:
        async with pg_client.local_settings({"app.x": "inside"}):
            chunks = [
                chunk
                async for chunk in pg_client.fetch_all_batched(
                    "SELECT current_setting('app.x', true) AS x", row_factory="tuple"
                )
            ]

        assert chunks == [[("inside",)]]

    async def test_a_batched_scan_awaits_before_ahead_of_its_first_statement(
        self, pg_client: PostgresClient
    ) -> None:
        async def before() -> None:
            raise CoreException.precondition("refused", code="before_refused")

        with pytest.raises(CoreException) as caught:
            async for _ in pg_client.fetch_all_batched("SELECT 1", before=before):
                pytest.fail("the scan ran after its before step refused")

        assert caught.value.code == "before_refused"

    @pytest.mark.parametrize("lazy", [True, False])
    async def test_a_carried_value_outlives_only_the_savepoints_opened_after_it(
        self, postgres_container: Any, lazy: bool
    ) -> None:
        client = PostgresClient()
        await client.initialize(
            dsn=_dsn(postgres_container), config=PostgresConfig(lazy_transaction=lazy)
        )
        setting = "SELECT current_setting('app.x', true)"

        try:
            async with client.transaction():
                with pytest.raises(RuntimeError):
                    async with client.transaction():
                        await client.carry_local_settings({"app.x": "a"})
                        raise RuntimeError

                # The rollback took the value with it, so carrying it again sets it again.
                await client.carry_local_settings({"app.x": "a"})
                assert await client.fetch_value(setting) == "a"

                with pytest.raises(RuntimeError):
                    async with client.transaction():
                        await client.carry_local_settings({"app.x": "a"})
                        raise RuntimeError

                # Set before that savepoint, the value outlived its rollback.
                await client.carry_local_settings({"app.x": "a"})
                assert await client.fetch_value(setting) == "a"

        finally:
            await client.close()

    async def test_a_name_in_another_case_is_the_same_setting(
        self, pg_client: PostgresClient
    ) -> None:
        async with pg_client.transaction():
            await pg_client.carry_local_settings({"app.x": "a"})
            await pg_client.carry_local_settings({"APP.X": "a"})

            with pytest.raises(CoreException) as refused:
                await pg_client.carry_local_settings({"App.X": "b"})

            assert refused.value.code == "postgres_session_settings_changed"

        with pytest.raises(CoreException) as refused:
            async with pg_client.local_settings({"app.y": "a", "APP.Y": "b"}):
                pass

        assert refused.value.code == "postgres_session_settings_changed"

    async def test_a_carry_during_the_first_statement_reaches_the_transaction(
        self, postgres_container: Any, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        client = PostgresClient()
        await client.initialize(
            dsn=_dsn(postgres_container), config=PostgresConfig(lazy_transaction=True)
        )
        set_local = PostgresClient._PostgresClient__set_local  # type: ignore[attr-defined]
        carried: list[asyncio.Task[None]] = []

        async def interleaved(conn: Any, values: Any) -> None:
            # The lazy root applies its carried values; a second carry lands meanwhile.
            if "app.a" in values and not carried:
                carried.append(asyncio.create_task(client.carry_local_settings({"app.b": "2"})))

                for _ in range(5):
                    await asyncio.sleep(0)

            await set_local(conn, values)

        monkeypatch.setattr(PostgresClient, "_PostgresClient__set_local", staticmethod(interleaved))

        try:
            async with client.transaction():
                await client.carry_local_settings({"app.a": "1"})
                await client.fetch_value("SELECT 1")
                await carried[0]

                assert await client.fetch_value("SELECT current_setting('app.b', true)") == "2"
        finally:
            await client.close()

    async def test_carrying_settings_needs_a_transaction(self, pg_client: PostgresClient) -> None:
        await pg_client.carry_local_settings({})

        with pytest.raises(CoreException) as refused:
            await pg_client.carry_local_settings({"app.x": "1"})

        assert refused.value.kind is ExceptionKind.INTERNAL

    async def test_a_bound_connection_runs_as_one_identity(self, pg_client: PostgresClient) -> None:
        # The first statement opens the transaction the pool commits at return, so each later
        # "root" transaction on the connection is a savepoint inside it.
        async with pg_client.bound_connection():
            await pg_client.fetch_value("SELECT 1")

            async with pg_client.local_settings({"app.x": "alice"}):
                await pg_client.fetch_value("SELECT 1")

            with pytest.raises(CoreException) as refused:
                async with pg_client.local_settings({"app.x": "bob"}):
                    await pg_client.fetch_value("SELECT 1")

        assert refused.value.code == "postgres_session_settings_changed"

    async def test_a_bound_connection_refuses_a_scan_as_another_identity(
        self, pg_client: PostgresClient
    ) -> None:
        async def scan(user: str) -> None:
            async for _ in pg_client.fetch_all_batched("SELECT 1", local_settings={"app.x": user}):
                pass

        async with pg_client.bound_connection():
            await pg_client.fetch_value("SELECT 1")
            await scan("alice")

            with pytest.raises(CoreException) as refused:
                await scan("bob")

        assert refused.value.code == "postgres_session_settings_changed"

    async def test_a_scan_in_the_scope_sets_them_before_every_fetch(
        self, pg_client: PostgresClient
    ) -> None:
        seen: list[tuple[Any, ...]] = []

        async with pg_client.local_settings({"app.x": "inside"}):
            async for chunk in pg_client.fetch_all_batched(
                "SELECT current_setting('app.x', true) FROM generate_series(1, 3)",
                batch_size=1,
                row_factory="tuple",
            ):
                seen += chunk
                await pg_client.execute("SELECT set_config('app.x', 'changed', true)")

        assert seen == [("inside",)] * 3

    async def test_a_scan_sets_the_values_it_was_given(self, pg_client: PostgresClient) -> None:
        values = {"app.x": "given"}

        async with pg_client.transaction():
            async for _ in pg_client.fetch_all_batched(
                "SELECT g FROM generate_series(1, 3) AS g", batch_size=1, local_settings=values
            ):
                values["app.x"] = "changed"

            assert await pg_client.fetch_value("SELECT current_setting('app.x', true)") == "given"

    async def test_a_nested_scope_carries_the_enclosing_values(
        self, pg_client: PostgresClient
    ) -> None:
        async with (
            pg_client.local_settings({"app.x": "a"}),
            pg_client.local_settings({"app.y": "b"}),
        ):
            both = "SELECT current_setting('app.x', true) || current_setting('app.y', true)"
            assert await pg_client.fetch_value(both) == "ab"

    async def test_an_empty_scope_runs_its_statements(self, pg_client: PostgresClient) -> None:
        async with pg_client.local_settings({}):
            assert await pg_client.fetch_value("SELECT 1") == 1


# ....................... #


class TestRefusals:
    async def test_each_table_a_statement_resolves_is_checked(self, app_role: Any) -> None:
        client, table = app_role
        guarded, plain = await table(), await table(rls=False)
        names = iter([guarded])

        # A dynamic relation resolves again for each statement: the first answer passes the
        # check, and the statements then read a table without RLS.
        def relation(_tenant: UUID | None) -> tuple[str, str]:
            return ("public", next(names, plain))

        ctx = context_from_modules(
            PostgresDepsModule(
                client=client,
                session_settings=_SETTINGS,
                rw_documents={
                    "notes": PostgresDocumentConfig(
                        read=relation,
                        write=relation,
                        bookkeeping_strategy="application",
                        rls=True,
                    )
                },
            )
        )

        with _as(ctx, uuid4()), pytest.raises(CoreException) as refused:
            await _titles(ctx)

        assert refused.value.code == "postgres_rls_inactive"

    async def test_a_missing_value_is_refused_before_any_statement(
        self, app_role: Any, pg_client: PostgresClient
    ) -> None:
        client, table = app_role
        ctx = _ctx(client, name := await table())

        with _as(ctx, uuid4()):
            await ctx.document.command(_SPEC).create(_CreateNote(title="kept"))

        # Unrefused, the policy would read no principal and return nothing, which looks the
        # same as an empty table: the refusal is the only difference.
        with (
            ctx.inv_ctx.bind_identity(tenant=TenantIdentity(tenant_id=uuid4())),
            pytest.raises(CoreException) as refused,
        ):
            await _titles(ctx)

        assert refused.value.code == "postgres_session_value_missing"
        assert await _rows(pg_client, name) == 1

    @pytest.mark.parametrize(
        "call",
        [
            pytest.param(lambda doc: doc.hold({"title": "a"}), id="hold"),
            pytest.param(lambda doc: doc.kill(uuid4()), id="kill"),
        ],
    )
    async def test_a_missing_value_is_refused_before_the_table_is_checked(
        self, app_role: Any, call: Callable[[Any], Awaitable[None]]
    ) -> None:
        # The table has no RLS: had its check run before the values, it would refuse instead.
        client, table = app_role
        ctx = _ctx(client, await table(rls=False))

        with (
            ctx.inv_ctx.bind_identity(tenant=TenantIdentity(tenant_id=uuid4())),
            pytest.raises(CoreException) as refused,
        ):
            async with client.transaction():
                await call(ctx.document.command(_HELD))

        assert refused.value.code == "postgres_session_value_missing"

    @pytest.mark.parametrize(
        ("shape", "rule"),
        [
            pytest.param({"owned": True}, "not forced", id="owner-unforced"),
            pytest.param({"policies": False}, "no policy", id="no-policy"),
        ],
    )
    async def test_the_catalog_rules(self, app_role: Any, shape: dict[str, bool], rule: str) -> None:
        client, table = app_role
        ctx = _ctx(client, await table(**shape))

        with _as(ctx, uuid4()), pytest.raises(CoreException) as refused:
            await _titles(ctx)

        assert (refused.value.code, rule in refused.value.summary) == (
            "postgres_rls_inactive",
            True,
        )

    async def test_an_owner_with_forced_rls_is_held_by_the_policies(self, app_role: Any) -> None:
        client, table = app_role
        ctx = _ctx(client, await table(owned=True, forced=True))

        with _as(ctx, uuid4()):
            await ctx.document.command(_SPEC).create(_CreateNote(title="a"))

        with _as(ctx, uuid4()):
            assert await _titles(ctx) == []

    async def test_a_table_without_rls_is_refused(self, app_role: Any) -> None:
        client, table = app_role
        ctx = _ctx(client, await table(rls=False))

        with _as(ctx, uuid4()), pytest.raises(CoreException) as refused:
            await _titles(ctx)

        assert refused.value.code == "postgres_rls_inactive"

    async def test_a_reopened_client_is_checked_again(
        self, app_role: Any, postgres_container: Any
    ) -> None:
        client, table = app_role
        name, check = await table(), PostgresRlsCheck()
        await check.ensure(client, "public", name)

        # Reopened as a role that bypasses RLS: the result proven on the earlier pool is gone.
        await client.close()
        await client.initialize(dsn=_dsn(postgres_container))

        with pytest.raises(CoreException) as refused:
            await check.ensure(client, "public", name)

        assert refused.value.code == "postgres_rls_inactive"

    async def test_a_role_that_bypasses_rls_is_refused(
        self, app_role: Any, pg_client: PostgresClient
    ) -> None:
        _, table = app_role
        ctx = _ctx(pg_client, await table())

        with _as(ctx, uuid4()), pytest.raises(CoreException) as refused:
            await _titles(ctx)

        assert (refused.value.code, "bypasses" in refused.value.summary) == (
            "postgres_rls_inactive",
            True,
        )
