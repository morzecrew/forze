"""The bookkeeping triggers ``forze schema sql`` prints for a database-bookkept document route,
and what ``forze schema diff`` makes of a catalog against them."""

from __future__ import annotations

from uuid import uuid4

import attrs
import pytest

from forze.base.exceptions import CoreException
from forze_postgres import (
    PostgresClient,
    PostgresDepsModule,
    owned_relations,
    resolve_owned_relations,
)
from forze_postgres.execution.deps.configs import PostgresDocumentConfig
from forze_postgres.kernel.catalog.introspect import PartitionCoverage, TriggerInfo
from forze_postgres.kernel.catalog.owned import (
    BookkeepingBinding,
    BookkeepingCatalog,
    bookkeeping_blocks,
    diff_bookkeeping,
    render_diff,
    render_sql,
)
from forze_postgres.kernel.catalog.owned.bookkeeping import BUMP_SOURCE, HISTORY_SOURCE
from tests.support.sql_statements import split_sql

# ----------------------- #

ORDERS = BookkeepingBinding(route="orders", schema="app", table="orders")
LINES = BookkeepingBinding(
    route="lines", schema="app", table="lines", history=("audit", "lines_history")
)


def _statements(*bindings: BookkeepingBinding) -> list[str]:
    return split_sql(
        render_sql([], version="9.9.9", after=bookkeeping_blocks(bindings, version="9.9.9"))
    )


def _config(
    write: object,
    *,
    strategy: str = "database",
    history: object = None,
    read: object = None,
    tenant_aware: bool = False,
) -> PostgresDocumentConfig:
    return PostgresDocumentConfig(
        read=write if read is None else read,  # type: ignore[arg-type]
        write=write,  # type: ignore[arg-type]
        history=history,  # type: ignore[arg-type]
        bookkeeping_strategy=strategy,  # type: ignore[arg-type]
        tenant_aware=tenant_aware,
    )


class TestTheRender:
    def test_one_function_per_schema_and_a_trigger_per_table(self) -> None:
        other = BookkeepingBinding(route="other", schema="app", table="other")
        statements = _statements(ORDERS, other)

        functions = [s for s in statements if s.startswith("CREATE OR REPLACE FUNCTION")]
        bumps = [s for s in statements if s.startswith("DO $forze$")]

        assert functions == [s for s in functions if "app.forze_bump_revision()" in s]
        assert len(functions) == 1
        # Partitioned tables first, then the rest, each only without the trigger yet.
        assert [(" = 'p'" in b, b.split(" ON ")[1].split("\n")[0]) for b in bumps] == [
            (True, "app.orders"),
            (True, "app.other"),
            (False, "app.orders"),
            (False, "app.other"),
        ]
        assert all("BEFORE UPDATE" in b and "FOR EACH ROW" in b for b in bumps)
        assert all("tgname = 'forze_bump_revision'" in b for b in bumps)

    def test_a_route_with_history_gets_two_statement_triggers(self) -> None:
        statements = _statements(LINES)
        history = [s for s in statements if "forze_history_" in s]

        assert any("app.forze_write_history()" in s for s in statements)
        assert [s.split()[2] for s in history] == ["forze_history_insert", "forze_history_update"]

        for statement, event in zip(history, ("INSERT", "UPDATE"), strict=True):
            assert f"AFTER {event} ON app.lines" in statement
            assert "REFERENCING NEW TABLE AS forze_written" in statement
            assert "FOR EACH STATEMENT" in statement
            assert "forze_write_history('audit', 'lines_history', 'app.lines')" in statement

    def test_a_tenant_aware_route_writes_the_tenant_into_history(self) -> None:
        tenanted = attrs.evolve(LINES, tenant_aware=True)

        (insert,) = [s for s in _statements(tenanted) if "forze_history_insert" in s]

        assert "forze_write_history('audit', 'lines_history', 'app.lines', 'tenant_id')" in insert
        assert "w.%I FROM forze_written" in HISTORY_SOURCE

    def test_a_route_without_history_gets_no_history_function(self) -> None:
        assert not any("forze_write_history" in s for s in _statements(ORDERS))

    def test_an_argument_with_a_quote_is_escaped(self) -> None:
        odd = BookkeepingBinding(route="odd", schema="app", table="it's", history=("app", "h"))

        (insert,) = [s for s in _statements(odd) if "forze_history_insert" in s]

        assert "'app.it''s'" in insert

    def test_the_bump_moves_rev_and_a_timestamp_the_update_left(self) -> None:
        assert "NEW.rev := OLD.rev + 1;" in BUMP_SOURCE
        assert "IF NEW.last_update_at IS NOT DISTINCT FROM OLD.last_update_at" in BUMP_SOURCE
        assert "to_jsonb(w) FROM forze_written" in HISTORY_SOURCE


# ....................... #


class TestTheBinding:
    def test_only_database_bookkept_routes_are_bound(self) -> None:
        deps = PostgresDepsModule(
            client=PostgresClient(),
            rw_documents={
                "kept": _config(("app", "kept"), history=("app", "kept_history")),
                "plain": _config(("app", "plain"), strategy="application"),
            },
        )

        relations = owned_relations(deps)

        assert relations.bookkeeping == (
            BookkeepingBinding(
                route="kept", schema="app", table="kept", history=("app", "kept_history")
            ),
        )
        assert relations.bookkeeping_skipped == ()

    def test_a_tenant_scoped_route_is_skipped(self) -> None:
        deps = PostgresDepsModule(
            client=PostgresClient(),
            rw_documents={"per_tenant": _config(lambda tenant: ("app", f"t_{tenant}"))},
        )

        relations = owned_relations(deps)

        assert (relations.bookkeeping, relations.bookkeeping_skipped) == ((), ("per_tenant",))

    def test_a_tenant_scoped_read_does_not_skip_a_static_write(self) -> None:
        config = _config(("app", "t"), read=lambda tenant: ("app", f"r_{tenant}"))
        deps = PostgresDepsModule(client=PostgresClient(), rw_documents={"r": config})

        relations = owned_relations(deps)

        assert [b.table for b in relations.bookkeeping] == ["t"]
        assert relations.bookkeeping_skipped == ()

    def test_a_tenant_aware_route_is_bound_tenant_aware(self) -> None:
        config = _config(("app", "t"), history=("app", "h"), tenant_aware=True)
        deps = PostgresDepsModule(client=PostgresClient(), rw_documents={"r": config})

        (binding,) = owned_relations(deps).bookkeeping

        assert binding.tenant_aware

    async def test_a_tenant_scoped_route_is_bound_once_per_tenant(self) -> None:
        deps = PostgresDepsModule(
            client=PostgresClient(),
            rw_documents={
                "s": _config(("app", "s")),
                "t": _config(lambda tenant: ("app", f"t_{tenant.hex[:4]}")),
            },
        )
        one, two = uuid4(), uuid4()

        unbound = await resolve_owned_relations(deps, tenants=())
        bound = await resolve_owned_relations(deps, tenants=[one, two])

        assert [b.table for b in unbound.bookkeeping] == ["s"]
        assert unbound.bookkeeping_skipped == ("t",)
        # A static route is bound once, whatever the tenants.
        assert [(b.route, b.table) for b in bound.bookkeeping] == [
            ("s", "s"),
            (f"t[{one}]", f"t_{one.hex[:4]}"),
            (f"t[{two}]", f"t_{two.hex[:4]}"),
        ]

    def test_routes_over_one_table_are_joined(self) -> None:
        deps = PostgresDepsModule(
            client=PostgresClient(),
            rw_documents={"a": _config(("app", "t")), "b": _config(("app", "t"))},
        )

        (binding,) = owned_relations(deps).bookkeeping

        assert binding.route == "a, b"

    def test_routes_over_one_table_with_two_histories_are_refused(self) -> None:
        deps = PostgresDepsModule(
            client=PostgresClient(),
            rw_documents={
                "a": _config(("app", "t"), history=("app", "h1")),
                "b": _config(("app", "t"), history=("app", "h2")),
            },
        )

        with pytest.raises(CoreException) as refused:
            owned_relations(deps)

        assert refused.value.code == "postgres_owned_relation_shared"


# ....................... #


def _trigger(
    name: str,
    tgtype: int,
    function: str,
    *args: str,
    new_table: str | None = None,
    enabled: bool = True,
    **restrictions: bool,
) -> TriggerInfo:
    return TriggerInfo(
        name=name,
        enabled=enabled,
        tgtype=tgtype,
        function=("app", function),
        arguments=args,
        new_table=new_table,
        **restrictions,
    )


def _leaf(
    name: str, *, bumped: bool = True, own: bool = False, leaf: bool = True
) -> PartitionCoverage:
    return PartitionCoverage(schema="app", name=name, leaf=leaf, bumped=bumped, own=own)


_BUMP = _trigger("forze_bump_revision", 1 | 2 | 16, "forze_bump_revision")
_HISTORY = (
    _trigger(
        "forze_history_insert",
        4,
        "forze_write_history",
        "audit",
        "lines_history",
        "app.lines",
        new_table="forze_written",
    ),
    _trigger(
        "forze_history_update",
        16,
        "forze_write_history",
        "audit",
        "lines_history",
        "app.lines",
        new_table="forze_written",
    ),
)
_FUNCTIONS = {
    ("app", "forze_bump_revision"): BUMP_SOURCE,
    ("app", "forze_write_history"): HISTORY_SOURCE,
}


def _diff(
    binding: BookkeepingBinding,
    triggers: tuple[TriggerInfo, ...] | None,
    functions: dict | None = None,
    **catalog_fields: object,
):
    catalog = BookkeepingCatalog(
        functions=_FUNCTIONS if functions is None else functions,
        triggers={(binding.schema, binding.table): triggers},
        **catalog_fields,  # type: ignore[arg-type]
    )

    return diff_bookkeeping([binding], catalog)


class TestTheDiff:
    def test_a_catalog_holding_everything_is_in_sync(self) -> None:
        assert _diff(LINES, (_BUMP, *_HISTORY)) == []

    @pytest.mark.parametrize("restriction", ["columns", "conditional"])
    def test_a_forze_trigger_that_fires_on_some_updates_only_differs(
        self, restriction: str
    ) -> None:
        restricted = attrs.evolve(_BUMP, **{restriction: True})

        (delta,) = _diff(ORDERS, (restricted,))

        assert [block.finding for block in delta.warnings] == ["bookkeeping_trigger_differs"]

    def test_an_inherited_clone_that_differs_is_changed_on_the_parent(self) -> None:
        clone = attrs.evolve(_BUMP, inherited=True, enabled=False)

        (delta,) = _diff(ORDERS, (clone,))
        (warning,) = delta.warnings

        assert warning.finding == "bookkeeping_trigger_differs"
        assert warning.commented == ()
        assert "change it there" in " ".join(warning.comments)

    def test_a_bump_of_some_columns_gets_no_second_one_beside_it(self) -> None:
        own = _trigger("orders_rev", 1 | 2 | 16, "rev_bump", columns=True)

        (delta,) = _diff(ORDERS, (own,))

        assert [block.finding for block in delta.warnings] == ["bookkeeping_bump_restricted"]
        assert delta.statements == ()

    def test_the_diff_text_heads_each_route_with_the_version(self) -> None:
        text = render_diff(_diff(ORDERS, ()), version="9.9.9")

        assert "-- forze 9.9.9 · app.orders (orders): " in text
        assert "CREATE TRIGGER forze_bump_revision BEFORE UPDATE ON app.orders" in text

    def test_a_clone_runs_the_function_of_its_parents_schema(self) -> None:
        # A partition in another schema than its partitioned table holds a clone calling the
        # parent schema's function.
        clone = attrs.evolve(_BUMP, inherited=True, function=("public", "forze_bump_revision"))

        assert _diff(ORDERS, (clone,)) == []

    def test_a_partitioned_partition_bumping_on_its_own_gets_no_bump_from_above(self) -> None:
        middle = _leaf("orders_mid", own=True, bumped=False, leaf=False)
        leaves = (middle, _leaf("orders_p0"))

        (delta,) = _diff(ORDERS, (), partitions={("app", "orders"): leaves})

        assert delta.statements == ()
        assert "orders_mid" in " ".join(delta.notes[0].comments)

    def test_a_partition_inheriting_forzes_trigger_gets_no_second_one(self) -> None:
        assert _diff(ORDERS, (attrs.evolve(_BUMP, inherited=True),)) == []

    def test_a_partition_without_an_enabled_bump_is_named(self) -> None:
        (delta,) = _diff(
            ORDERS,
            (_BUMP,),
            partitions={("app", "orders"): (_leaf("orders_p0"), _leaf("orders_p1", bumped=False))},
        )

        (warning,) = delta.warnings
        assert warning.finding == "bookkeeping_partition_unbumped"
        assert "orders_p1" in " ".join(warning.comments)

    def test_partition_and_trigger_names_are_quoted_in_the_comments(self) -> None:
        own = _trigger("Orders Rev", 1 | 2 | 16, "rev_bump", columns=True)
        leaves = (_leaf("Orders P1", bumped=False),)

        (delta,) = _diff(ORDERS, (own,), partitions={("app", "orders"): leaves})
        text = " ".join(comment for block in delta.warnings for comment in block.comments)

        assert ('"Orders P1"' in text, '"Orders Rev"' in text) == (True, True)

    def test_partitions_bumping_on_their_own_get_no_bump_from_the_parent(self) -> None:
        # Postgres would clone a parent trigger onto each leaf, beside the leaf's own bump.
        leaves = (
            _leaf("orders_p0", own=True),
            _leaf("orders_p1", own=True, bumped=False),  # an UPDATE OF one still runs beside
        )

        (delta,) = _diff(ORDERS, (), partitions={("app", "orders"): leaves})

        assert delta.statements == ()
        assert "orders_p0, orders_p1" in " ".join(delta.notes[0].comments)

    def test_partitions_bumping_on_their_own_beside_forzes_clone_are_warned_about(self) -> None:
        leaves = (_leaf("orders_p0", own=True), _leaf("orders_p1"))

        (delta,) = _diff(ORDERS, (_BUMP,), partitions={("app", "orders"): leaves})

        assert [block.finding for block in delta.warnings] == ["bookkeeping_bumped_twice"]
        assert "orders_p0" in " ".join(delta.warnings[0].comments)

    def test_a_bound_leaf_of_a_bound_parent_gets_its_bump_from_the_parent(self) -> None:
        parent = BookkeepingBinding(route="p", schema="app", table="p")
        leaf = BookkeepingBinding(route="leaf", schema="app", table="p0")
        catalog = BookkeepingCatalog(
            functions=_FUNCTIONS,
            triggers={("app", "p"): (), ("app", "p0"): ()},
            partitions={("app", "p"): (_leaf("p0", bumped=False),)},
        )

        for bindings in ([parent, leaf], [leaf, parent]):
            deltas = diff_bookkeeping(bindings, catalog)
            created = [
                block.statement
                for delta in deltas
                for block in delta.statements
                if block.statement and "forze_bump_revision BEFORE" in block.statement
            ]

            assert len(created) == 1 and " ON app.p\n" in created[0]

    def test_a_function_of_the_name_that_is_no_trigger_function_is_refused(self) -> None:
        (delta,) = _diff(
            ORDERS,
            (_BUMP,),
            not_trigger_functions=frozenset({("app", "forze_bump_revision")}),
        )

        assert [block.finding for block in delta.refusals] == ["bookkeeping_function_not_trigger"]
        assert delta.statements == ()

    def test_a_missing_or_changed_function_is_created_or_replaced(self) -> None:
        (missing,) = _diff(ORDERS, (_BUMP,), functions={})
        (changed,) = _diff(
            ORDERS, (_BUMP,), functions={("app", "forze_bump_revision"): "BEGIN RETURN NEW; END;"}
        )

        for delta in (missing, changed):
            (block,) = delta.statements
            assert block.statement is not None
            assert block.statement.startswith(
                "CREATE OR REPLACE FUNCTION app.forze_bump_revision()"
            )

    def test_a_dropped_trigger_is_created_again(self) -> None:
        (delta,) = _diff(LINES, (_BUMP, _HISTORY[0]))

        (block,) = delta.statements
        assert block.statement is not None
        assert block.statement.startswith("CREATE TRIGGER forze_history_update AFTER UPDATE")
        assert (delta.refusals, delta.warnings) == ((), ())

    def test_a_table_keeping_its_own_revision_gets_no_second_bump(self) -> None:
        own = _trigger("orders_rev", 1 | 2 | 16, "rev_bump")

        (delta,) = _diff(ORDERS, (own,))

        assert delta.statements == ()
        assert "orders_rev" in " ".join(delta.notes[0].comments)

    def test_a_table_with_both_bumps_is_warned_about(self) -> None:
        own = _trigger("orders_rev", 1 | 2 | 16, "rev_bump")

        (delta,) = _diff(ORDERS, (own, _BUMP))

        assert [block.finding for block in delta.warnings] == ["bookkeeping_bumped_twice"]

    def test_a_table_writing_its_own_history_gets_none_of_forzes(self) -> None:
        own = _trigger("lines_history", 1 | 8 | 16, "log_history")

        (delta,) = _diff(LINES, (_BUMP, own))

        assert delta.statements == ()
        assert len(delta.notes) == 2

    def test_an_insert_history_of_ones_own_leaves_updates_to_forze(self) -> None:
        # An INSERT trigger can write only the new row, so forze's UPDATE one completes it.
        own = _trigger("lines_log", 1 | 4, "log_history")

        (delta,) = _diff(LINES, (_BUMP, own))

        assert [block.statement.split()[2] for block in delta.statements] == [
            "forze_history_update"
        ]
        assert len(delta.notes) == 1

    def test_an_update_of_history_of_ones_own_is_partial(self) -> None:
        # It writes nothing for an update of any other column; forze's beside it would write
        # its updates twice.
        inserts = _trigger("lines_new", 1 | 4, "log_history")
        some = _trigger("lines_title", 1 | 16, "log_history", columns=True)

        (delta,) = _diff(LINES, (_BUMP, inserts, some))

        assert delta.statements == ()
        assert [block.finding for block in delta.warnings] == ["bookkeeping_history_partial"]

    def test_an_update_history_of_ones_own_alone_is_warned_about(self) -> None:
        # It may write the superseded row, which a creation's row from forze would collide with.
        own = _trigger("lines_log", 1 | 16, "log_history")

        (delta,) = _diff(LINES, (_BUMP, own))

        assert delta.statements == ()
        assert [block.finding for block in delta.warnings] == ["bookkeeping_history_unclear"]

    def test_history_of_ones_own_on_insert_and_update_keeps_both(self) -> None:
        inserts = _trigger("lines_new", 1 | 4, "log_history")
        updates = _trigger("lines_upd", 1 | 16, "log_history")

        (delta,) = _diff(LINES, (_BUMP, inserts, updates))

        assert (delta.statements, delta.warnings) == ((), ())
        assert len(delta.notes) == 2

    def test_a_forze_trigger_that_differs_is_a_warning(self) -> None:
        disabled = _trigger("forze_bump_revision", 1 | 2 | 16, "forze_bump_revision", enabled=False)

        (delta,) = _diff(ORDERS, (disabled,))

        assert [block.finding for block in delta.warnings] == ["bookkeeping_trigger_differs"]
        assert delta.statements == ()

    def test_a_missing_table_is_a_refusal(self) -> None:
        (delta,) = _diff(ORDERS, None)

        assert [block.finding for block in delta.refusals] == ["bookkeeping_table_missing"]


def test_a_dollar_quoted_body_keeps_its_semicolons_whatever_its_tag() -> None:
    text = "SELECT 1; CREATE FUNCTION f() RETURNS int AS $body1$ SELECT 1; $body1$; SELECT $$;$$;"

    assert split_sql(text) == [
        "SELECT 1",
        "CREATE FUNCTION f() RETURNS int AS $body1$ SELECT 1; $body1$",
        "SELECT $$;$$",
    ]
