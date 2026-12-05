"""The SQLite documents file against the shared batteries the mock and the real stores run:
owned reads, rollback on request, the identity scenarios and the document parity suites."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Iterable
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import attrs
import pytest
from pydantic import BaseModel

from forze.application.contracts.cache import CacheSpec
from forze.application.contracts.document import DocumentSpec, DocumentWriteTypes, KeyedCreate
from forze.application.contracts.querying import FULL_QUERY_CAPABILITIES
from forze.application.execution import Deps
from forze.base.exceptions import CoreException, ExceptionKind
from forze.domain.models import BaseDTO, CreateDocumentCmd, Document, ReadDocument
from forze.testing import context_from_modules
from forze_identity.authn.application.specs import session_spec, totp_credential_spec
from forze_identity.authn.domain.models.factors import CreateTotpCredentialCmd
from forze_mock import MockDepsModule
from forze_mock.adapters import MockDocumentAdapter, MockState
from tests.support.cursor_parity import CursorCreate, CursorDoc, CursorRead, assert_cursor_parity
from tests.support.document_merge_update import (
    MergeCreate,
    MergeDoc,
    MergeRead,
    MergeUpdate,
    assert_updates_merge,
    assert_updates_replace,
)
from tests.support.owned_reads_conformance import (
    OWNED_READS_BATTERY,
    OwnedReadsHarness,
    mock_read_cache,
    owned_spec,
)
from tests.support.owned_reads_conformance import Check as OwnedCheck
from tests.support.query_dsl_corpus import (
    CORPUS_FILTER_LIMITS,
    CombinedDocPort,
    CorpusCreate,
    CorpusDoc,
    CorpusRead,
    run_parity_cases,
)
from tests.support.second_factor_conformance import (
    SECOND_FACTOR_SPECS,
    run_challenge_store_scenario,
    run_mfa_ticket_concurrency_scenario,
    run_recovery_concurrency_scenario,
    run_totp_concurrency_scenario,
)
from tests.support.session_purge_conformance import run_session_purge_scenario
from tests.support.sqlite_store import TX, SqliteStoreHarness, sqlite_store
from tests.support.tx_rollback_only_conformance import (
    TX_ROLLBACK_ONLY_BATTERY,
    RollbackOnlyHarness,
)
from tests.support.tx_rollback_only_conformance import Check as RollbackCheck
from tests.support.unbounded_scan_parity import (
    ScanCreate,
    ScanDoc,
    ScanRead,
    run_id_first_cursor_parity,
    run_unbounded_scan_parity,
)
from tests.support.unique_index_conformance import UNIQUE_INDEX_SPEC, assert_unique_indexes
from tests.support.upsert_modes import (
    ModeCreate,
    ModeDoc,
    ModeRead,
    ModeUpdate,
    assert_upsert_modes,
)
from tests.support.webauthn_conformance import (
    WEBAUTHN_SPECS,
    run_bound_assertion_scenario,
    run_concurrent_duplicate_scenario,
    run_concurrent_login_scenario,
    run_enrolment_race_scenario,
    run_paging_scenario,
    run_passkey_scenario,
    run_refused_enrolment_registration_scenario,
)

# ----------------------- #


@pytest.fixture
async def open_store(tmp_path: Path) -> AsyncIterator[Any]:
    opened: list[SqliteStoreHarness] = []

    def build(documents: Iterable[str], **kwargs: Any) -> SqliteStoreHarness:
        harness = sqlite_store(tmp_path / uuid4().hex[:8], documents=documents, **kwargs)
        opened.append(harness)
        return harness

    yield build

    for harness in opened:
        await harness.close()


def _names(specs: Iterable[DocumentSpec[Any, Any, Any, Any]]) -> list[str]:
    return [str(spec.name) for spec in specs]


# ....................... #


@pytest.fixture(params=["uncached", "cached"])
def owned(request: pytest.FixtureRequest, open_store: Any) -> OwnedReadsHarness:
    cached = request.param == "cached"
    cache = CacheSpec(name="owned_cache")
    cache_deps, cache_holds = mock_read_cache(cache)
    spec = owned_spec("owned", **({"cache": cache} if cached else {}))
    store = open_store(["owned"], extra=Deps.plain(cache_deps))

    return OwnedReadsHarness(
        query=store.ctx.document.query(spec),
        command=store.ctx.document.command(spec),
        spec_name=str(spec.name),
        cache_holds=cache_holds if cached else None,
    )


@pytest.mark.conformance(plane="owned_reads", engine="sqlite")
@pytest.mark.parametrize("check", OWNED_READS_BATTERY, ids=lambda check: check.__name__)
async def test_owned_reads_battery(check: OwnedCheck, owned: OwnedReadsHarness) -> None:
    await check(owned)


# ....................... #


KEYS = DocumentSpec(
    name="keys",
    read=ModeRead,
    write=DocumentWriteTypes(domain=ModeDoc, create_cmd=ModeCreate, update_cmd=ModeUpdate),
)


@pytest.fixture
def rollback(open_store: Any, caplog: pytest.LogCaptureFixture) -> RollbackOnlyHarness:
    store = open_store(["keys"])

    async def write(key: str) -> None:
        await store.ctx.document.command(KEYS).create(ModeCreate(name=key, qty=0))

    async def stored() -> set[str]:
        page = await store.ctx.document.query(KEYS).find_many()
        return {row.name for row in page.hits}

    return RollbackOnlyHarness(
        ctx=store.ctx,
        route=TX,
        write=write,
        stored=stored,
        savepoints=True,
        caplog=caplog,
        backend="sqlite",
    )


@pytest.mark.conformance(plane="tx_rollback_only", engine="sqlite")
@pytest.mark.parametrize("check", TX_ROLLBACK_ONLY_BATTERY, ids=lambda check: check.__name__)
async def test_tx_rollback_only_battery(
    check: RollbackCheck, rollback: RollbackOnlyHarness
) -> None:
    await check(rollback)


async def test_a_second_scope_begins_only_after_the_first_commits(open_store: Any) -> None:
    store = open_store(["keys"])
    command = store.ctx.document.command(KEYS)
    order: list[str] = []
    inside = asyncio.Event()
    release = asyncio.Event()

    async def first() -> None:
        async with store.ctx.tx_ctx.scope(TX):
            order.append("first begins")
            await command.create(ModeCreate(name="first", qty=0))
            inside.set()
            await release.wait()
            order.append("first commits")

    async def second() -> None:
        await inside.wait()

        async with store.ctx.tx_ctx.scope(TX):
            order.append("second begins")
            await command.create(ModeCreate(name="second", qty=0))

    tasks = [asyncio.create_task(first()), asyncio.create_task(second())]
    await inside.wait()
    await asyncio.sleep(0.05)
    assert order == ["first begins"]
    release.set()
    await asyncio.gather(*tasks)
    assert order == ["first begins", "first commits", "second begins"]


async def test_a_lock_asked_of_the_route_is_refused(open_store: Any) -> None:
    store = open_store(["keys"])

    with pytest.raises(CoreException) as refused:
        store.ctx.tx_locks(TX)

    assert refused.value.code == "tx_lock_unsupported"


# ....................... #


async def test_the_challenge_store(open_store: Any) -> None:
    await run_challenge_store_scenario(open_store(_names(SECOND_FACTOR_SPECS)).ctx)


async def test_the_session_purge_keeps_a_rotated_row_for_its_retention(open_store: Any) -> None:
    await run_session_purge_scenario(open_store([str(session_spec.name)]).ctx)


async def test_one_totp_code_verified_twice_at_once_passes_once(open_store: Any) -> None:
    await run_totp_concurrency_scenario(open_store(_names(SECOND_FACTOR_SPECS)).ctx)


async def test_recovery_codes_under_concurrency(open_store: Any) -> None:
    await run_recovery_concurrency_scenario(open_store(_names(SECOND_FACTOR_SPECS)).ctx)


async def test_a_login_ticket_is_used_once_within_its_attempts(open_store: Any) -> None:
    await run_mfa_ticket_concurrency_scenario(open_store(_names(SECOND_FACTOR_SPECS)).ctx)


async def test_two_concurrent_totp_confirmations_leave_one_credential(open_store: Any) -> None:
    ctx = open_store(_names(SECOND_FACTOR_SPECS)).ctx
    command = ctx.document.command(totp_credential_spec)
    principal = uuid4()

    def confirm() -> Any:
        return command.create(
            CreateTotpCredentialCmd(
                principal_id=principal,
                secret="sealed:x",
                algorithm="SHA1",
                digits=6,
                period=30,
                last_step=0,
            )
        )

    results = await asyncio.gather(confirm(), confirm(), return_exceptions=True)
    refused = [r for r in results if isinstance(r, BaseException)]

    assert len(refused) == 1
    assert isinstance(refused[0], CoreException)
    assert refused[0].kind is ExceptionKind.CONFLICT
    assert await ctx.document.query(totp_credential_spec).count() == 1


@pytest.mark.conformance(plane="unique_indexes", engine="sqlite")
async def test_unique_index_battery(open_store: Any) -> None:
    ctx = open_store([str(UNIQUE_INDEX_SPEC.name)]).ctx

    await assert_unique_indexes(
        ctx.document.command(UNIQUE_INDEX_SPEC),
        ctx.document.query(UNIQUE_INDEX_SPEC),
        update_matching=False,
    )


async def test_register_log_in_revoke_and_deactivate(open_store: Any) -> None:
    await run_passkey_scenario(open_store(_names(WEBAUTHN_SPECS)).ctx)


async def test_concurrent_logins_of_one_passkey(open_store: Any) -> None:
    await run_concurrent_login_scenario(open_store(_names(WEBAUTHN_SPECS)).ctx)


async def test_a_concurrent_duplicate_credential_is_refused(open_store: Any) -> None:
    await run_concurrent_duplicate_scenario(open_store(_names(WEBAUTHN_SPECS)).ctx)


async def test_passkeys_page(open_store: Any) -> None:
    await run_paging_scenario(open_store(_names(WEBAUTHN_SPECS)).ctx)


async def test_a_bound_assertion(open_store: Any) -> None:
    await run_bound_assertion_scenario(open_store(_names(WEBAUTHN_SPECS)).ctx)


async def test_an_enrolment_race(open_store: Any) -> None:
    await run_enrolment_race_scenario(open_store(_names(WEBAUTHN_SPECS)).ctx)


async def test_a_refused_enrolment_registers_nothing(open_store: Any) -> None:
    await run_refused_enrolment_registration_scenario(open_store(_names(WEBAUTHN_SPECS)).ctx, TX)


# ....................... #


async def test_dsl_parity(open_store: Any) -> None:
    spec = DocumentSpec(
        name="dsl_corpus",
        read=CorpusRead,
        write=DocumentWriteTypes(domain=CorpusDoc, create_cmd=CorpusCreate),
        filter_limits=CORPUS_FILTER_LIMITS,
    )
    ctx = open_store(["dsl_corpus"]).ctx
    doc = CombinedDocPort(command=ctx.document.command(spec), query=ctx.document.query(spec))

    # Every filter runs; aggregates are refused, which the corpus checks as unsupported.
    caps = attrs.evolve(FULL_QUERY_CAPABILITIES, supports_aggregates=False)

    await run_parity_cases(doc, caps, backend="sqlite")


@attrs.define
class _CursorPort:
    command: Any
    query: Any

    async def create(self, cmd: Any) -> Any:
        return await self.command.create(cmd)

    async def find_cursor(self, *, filters: Any, cursor: Any, sorts: Any) -> Any:
        return await self.query.find_cursor(filters, cursor=cursor, sorts=sorts)


async def test_cursor_parity(open_store: Any) -> None:
    spec = DocumentSpec(
        name="cursor_parity",
        read=CursorRead,
        write=DocumentWriteTypes(domain=CursorDoc, create_cmd=CursorCreate),
    )
    ctx = open_store(["cursor_parity"]).ctx
    oracle = MockDocumentAdapter(
        spec=spec,
        state=MockState(),
        namespace="cursor_parity",
        read_model=CursorRead,
        domain_model=CursorDoc,
    )

    await assert_cursor_parity(
        _CursorPort(command=ctx.document.command(spec), query=ctx.document.query(spec)), oracle
    )


def _scan_ports(open_store: Any) -> tuple[Any, Any]:
    spec = DocumentSpec(
        name="scan",
        read=ScanRead,
        write=DocumentWriteTypes(domain=ScanDoc, create_cmd=ScanCreate),
    )
    ctx = open_store(["scan"]).ctx

    return ctx.document.command(spec), ctx.document.query(spec)


async def test_a_read_without_a_limit_orders_ties_by_id(open_store: Any) -> None:
    await run_unbounded_scan_parity(*_scan_ports(open_store), aggregates=False)


async def test_a_cursor_sorted_by_id_first_orders_by_id(open_store: Any) -> None:
    await run_id_first_cursor_parity(*_scan_ports(open_store))


async def test_an_update_merges_into_a_stored_mapping_and_model(open_store: Any) -> None:
    spec = DocumentSpec(
        name="merge",
        read=MergeRead,
        write=DocumentWriteTypes(domain=MergeDoc, create_cmd=MergeCreate, update_cmd=MergeUpdate),
    )
    ctx = open_store(["merge"]).ctx

    await assert_updates_merge(ctx.document.command(spec), ctx.document.query(spec))
    await assert_updates_replace(ctx.document.command(spec), ctx.document.query(spec))


@pytest.mark.parametrize("set_based", [False, True])
async def test_a_mirror_and_skip_none_write_what_the_other_stores_write(
    open_store: Any, set_based: bool
) -> None:
    ctx = open_store(["keys"]).ctx

    await assert_upsert_modes(
        ctx.document.command(KEYS),
        ctx.document.query(KEYS),
        [uuid4() for _ in range(3)],
        set_based=set_based,
    )


class _ItemFields(BaseModel):
    login: str
    note: str | None = None


class ItemCreate(CreateDocumentCmd, _ItemFields):
    pass


class Item(Document, _ItemFields):
    pass


class ItemRead(ReadDocument, _ItemFields):
    pass


class ItemUpdate(BaseDTO):
    note: str | None = None


ITEMS = DocumentSpec(
    name="items",
    read=ItemRead,
    write=DocumentWriteTypes(domain=Item, create_cmd=ItemCreate, update_cmd=ItemUpdate),
)
A, B, C, D, E = (UUID(int=index) for index in range(1, 6))


async def _write_steps(ctx: Any) -> list[Any]:
    """Every step's outcome, rows as ``(id, rev, login, note)`` and refusals as kind and code."""

    command, query = ctx.document.command(ITEMS), ctx.document.query(ITEMS)
    names = {A: "A", B: "B", C: "C", D: "D", E: "E"}
    out: list[Any] = []

    def shape(value: Any) -> Any:
        if value is None:
            return None

        if isinstance(value, list | tuple):
            return [shape(item) for item in value]

        if hasattr(value, "hits"):
            return shape(list(value.hits))

        return names.get(value.id, "new"), value.rev, value.login, value.note

    async def step(label: str, call: Any) -> None:
        try:
            out.append((label, shape(await call())))

        except CoreException as error:
            out.append((label, "refused", error.kind, error.code))

    await step("create a", lambda: command.create(ItemCreate(login="a"), id=A))
    await step("create b", lambda: command.create(ItemCreate(login="b"), id=B))
    await step("create at a taken id", lambda: command.create(ItemCreate(login="a2"), id=A))
    await step("touch both", lambda: command.touch_many([A, B]))
    await step("touch with one stale rev", lambda: command.touch_many([A, B], revs=[1, 2]))
    await step("touch one id twice", lambda: command.touch_many([A, A]))
    await step("after the touches", lambda: query.get_many([A, B]))
    await step("ensure a new id", lambda: command.ensure(C, ItemCreate(login="c")))
    await step("ensure it again", lambda: command.ensure(C, ItemCreate(login="c2")))
    await step(
        "ensure one old, one new",
        lambda: command.ensure_many(
            [KeyedCreate(C, ItemCreate(login="c3")), KeyedCreate(D, ItemCreate(login="d"))]
        ),
    )
    await step("upsert a new id", lambda: command.upsert(E, ItemCreate(login="e"), ItemUpdate(note="u")))
    await step("upsert it again", lambda: command.upsert(E, ItemCreate(login="e2"), ItemUpdate(note="u2")))
    await step("update a missing id", lambda: command.update(UUID(int=99), 1, ItemUpdate(note="n")))
    await step("kill a", lambda: command.kill(A))
    await step("read a", lambda: query.get(A))
    await step("kill b twice in one call", lambda: command.kill_many([B, B]))
    await step("read b", lambda: query.get(B))
    await step("every row", lambda: query.find_many(sorts={"login": "asc"}))

    return out


async def test_writes_leave_what_the_mock_leaves_step_by_step(open_store: Any) -> None:
    mine = await _write_steps(open_store(["items"]).ctx)
    theirs = await _write_steps(context_from_modules(MockDepsModule()))

    assert mine == theirs
    # The oracle agreeing is not enough on its own: the steps must have done something.
    assert mine[-1] == (
        "every row",
        [("B", 2, "b", None), ("C", 1, "c", None), ("D", 1, "d", None), ("E", 2, "e", "u2")],
    )
    assert ("touch one id twice", "refused", ExceptionKind.PRECONDITION, "core.precondition") in mine
    assert ("kill b twice in one call", "refused", ExceptionKind.PRECONDITION, "core.precondition") in mine
