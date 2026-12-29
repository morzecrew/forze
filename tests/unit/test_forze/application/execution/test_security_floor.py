"""The persisted security floor: the startup step that reads it, the writes that raise it, the
grants beside it, and what a raise does to a running process.

Every runtime here shares one :class:`MockState`, so a record one process writes is the record
the next one boots against, as one store serves a deployment's processes.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager, contextmanager
from datetime import timedelta
from pathlib import Path
from typing import Any
from uuid import UUID

import pytest
from pydantic import BaseModel

from forze.application.contracts.audit import AuditDepKey, AuditEntry, AuditOutcome
from forze.application.contracts.authn import AuthnIdentity
from forze.application.contracts.crypto import (
    DEFAULT_MAX_GRANT,
    AesGcmAead,
    ChaCha20Poly1305Aead,
    CryptoPolicy,
    DeterministicCipherDepKey,
    KeyRef,
    KeyringDepKey,
    RecoveryGrant,
    SecurityFloorDepKey,
    SecurityFloorState,
    StaticKeyDirectory,
    keyset_floor_name,
    migration_floor_name,
    security_floor_contributions,
    security_floor_spec,
)
from forze.application.contracts.crypto.floor import KeyringSealedStore, SecurityFloorUpdate
from forze.application.contracts.deps import Deps, routed_constant
from forze.application.contracts.deps.proxy import PortProxy
from forze.application.contracts.document import (
    DocumentCommandDepKey,
    DocumentQueryDepKey,
)
from forze.application.contracts.execution import LifecycleStep
from forze.application.contracts.transaction import (
    IsolationLevel,
    TransactionManagerDepKey,
    TxCapabilities,
)
from forze.application.execution import (
    POSTURE_REFUSED,
    CryptoDepsModule,
    DeploymentProfile,
    ExecutionContext,
    ExecutionRuntime,
    Exempt,
    ProductionPosture,
    build_runtime,
)
from forze.application.execution.background.probes import evaluate_readiness
from forze.application.execution.crypto import floor as floor_exec
from forze.application.execution.crypto.floor import (
    READER_FLOOR_STEP,
    SECURITY_FLOOR_REFRESH_STEP,
    SECURITY_FLOOR_STEP,
    grant_recovery,
    init_security_floor,
    raise_named_floor,
    raise_security_floor,
    read_floor_record,
    read_named_floor,
)
from forze.application.execution.interception import CooperativeInterceptor, bind_interceptors
from forze.application.integrations.crypto import Keyring
from forze.base.crypto import parse_frame, unpack_envelope
from forze.base.exceptions import CoreException, exc
from forze.base.primitives import utcnow
from forze.testing.context import context_from_deps
from forze_kits.integrations.audit import AuditDepsModule, audit_record_spec
from forze_kms.local import LockableKeyManagement
from forze_mock import MockDepsModule, MockKeyManagement, MockRouteConfig, MockState
from forze_sqlite import (
    ConfigurableSqliteDocument,
    ConfigurableSqliteTx,
    SqliteClient,
    SqliteDepsModule,
    SqliteTxManager,
)
from tests.support.security_floor import advance_floor_clock, epoch_grant, floor_record
from tests.support.security_floor_conformance import SECURITY_FLOOR_BATTERY, Check, audit_deps
from tests.support.sqlite_store import MASTER, TX, sqlite_store

# ----------------------- #

_GCM = "fzev1/aes-256-gcm"
_GCM_CHUNKED = "fzec1/aes-256-gcm"
_SIV = "fzsiv1/aes-256-siv"
_CHACHA = "fzev1/chacha20-poly1305"
_OPERATOR = UUID("00000000-0000-4000-8000-0000000000aa")


class _Settings(BaseModel):
    env: str | None = None


class _Audit:
    def __init__(self, *, broken: BaseException | None = None) -> None:
        self.entries: list[AuditEntry] = []
        self.broken = broken

    async def record(self, entry: AuditEntry) -> None:
        if self.broken is not None:
            raise self.broken

        self.entries.append(entry)


class _NoEnlistmentReport:
    """Delegates to a document adapter while hiding its enlistment report."""

    def __init__(self, inner: Any) -> None:
        self._inner = inner

    def __getattr__(self, name: str) -> Any:
        if name == "is_transactionally_enlisted":
            raise AttributeError(name)

        return getattr(self._inner, name)


class _NoSavepointTxManager:
    """A transaction manager reporting no savepoints, with nested scopes sharing the root."""

    def __init__(self, inner: Any) -> None:
        self._inner = inner

    @property
    def scope_key(self) -> Any:
        return self._inner.scope_key

    def capabilities(self) -> TxCapabilities:
        return TxCapabilities(isolation=frozenset(IsolationLevel))

    def is_transactionally_enlisted(self) -> bool:
        return self._inner.is_transactionally_enlisted()

    @asynccontextmanager
    async def transaction(
        self, *, read_only: bool = False, isolation: Any = None
    ) -> AsyncIterator[None]:
        if self._inner.file.in_transaction():
            yield
            return

        async with self._inner.transaction(read_only=read_only, isolation=isolation):
            yield


class _ClientlessGateway:
    """Delegates to a gateway without exposing the client behind it."""

    client: Any = None

    def __init__(self, inner: Any) -> None:
        self._inner = inner

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


class _ClientlessWriteEnlistmentWrapper(_NoEnlistmentReport):
    """Hides enlistment and the write gateway's client; the read gateway keeps its client."""

    @property
    def write_gw(self) -> Any:
        inner = self._inner.write_gw

        return None if inner is None else _ClientlessGateway(inner)


class _ClientAttrTxManager:
    """Exposes the inner manager's file through a client attribute, as Mongo/Postgres do."""

    def __init__(self, inner: Any) -> None:
        self._inner = inner

    @property
    def client(self) -> Any:
        return self._inner.file

    @property
    def scope_key(self) -> Any:
        return self._inner.scope_key

    def capabilities(self) -> TxCapabilities:
        return self._inner.capabilities()

    def is_transactionally_enlisted(self) -> bool:
        return self._inner.is_transactionally_enlisted()

    @asynccontextmanager
    async def transaction(
        self, *, read_only: bool = False, isolation: Any = None
    ) -> AsyncIterator[None]:
        async with self._inner.transaction(read_only=read_only, isolation=isolation):
            yield


@pytest.fixture
def state() -> MockState:
    return MockState()


def _runtime(
    state: MockState,
    *,
    epoch: int = 3,
    declared: int = 0,
    max_grant: timedelta = DEFAULT_MAX_GRANT,
    specs: bool = True,
    refresh: timedelta | None = None,
    audit: _Audit | None = None,
    routes: dict[str, MockRouteConfig] | None = None,
    posture: ProductionPosture | None = None,
    deployment: DeploymentProfile = DeploymentProfile.SERVERLESS,
    lifecycle_steps: tuple[LifecycleStep, ...] = (),
    deterministic: bool = False,
) -> ExecutionRuntime:
    return build_runtime(
        (
            MockDepsModule(state=state, routes=routes),
            CryptoDepsModule(
                kms=MockKeyManagement(),
                directory=StaticKeyDirectory(KeyRef(key_id="cmk")),
                required_crypto=CryptoPolicy(name=f"app/{epoch}", epoch=epoch),
                security_floor=declared,
                floor_record=True,
                floor_refresh=refresh,
                max_grant=max_grant,
                deterministic_root=b"r" * 32 if deterministic else None,
            ),
        ),
        deps=Deps.plain({AuditDepKey: lambda ctx: audit}) if audit is not None else (),
        specs=security_floor_contributions() if specs else None,
        posture=posture,
        deployment=deployment,
        lifecycle_steps=lifecycle_steps,
    )


@contextmanager
def _operator(ctx: ExecutionContext) -> Iterator[None]:
    with ctx.inv_ctx.bind_identity(authn=AuthnIdentity(principal_id=_OPERATOR), tenant=None):
        yield


@asynccontextmanager
async def _run(runtime: ExecutionRuntime) -> AsyncIterator[tuple[ExecutionContext, Any]]:
    async with runtime.scope():
        ctx = runtime.get_context()

        yield ctx, ctx.deps.provide(SecurityFloorDepKey)


async def _at(state: MockState, epoch: int, *, withdraw: tuple[tuple[str, str], ...] = ()) -> None:
    """Initialize the record and raise it to *epoch*, from a process running that epoch."""

    async with _run(_runtime(state, epoch=epoch)) as (ctx, floor):
        with _operator(ctx):
            await init_security_floor(ctx, floor, reason="first")

            if epoch > 0 or withdraw:
                await raise_security_floor(
                    ctx, floor, to=epoch or None, withdraw=withdraw, reason="incident"
                )


def _code(info: pytest.ExceptionInfo[CoreException]) -> str:
    return info.value.code


_DOUBLES: tuple[Exempt, ...] = tuple(
    Exempt(target=f"crypto:synthetic:{component}", reason="a unit test's mocks")
    for component in ("crypto.kms.mock", "crypto.deterministic")
)


def _posture(exempt: tuple[Exempt, ...] = ()) -> ProductionPosture:
    return ProductionPosture(
        settings=_Settings(env="prod"),
        environment="env",
        non_production={"dev"},
        exempt=(*_DOUBLES, *exempt),
    )


# ....................... #


class TestModuleOptions:
    def _module(self, **kwargs: Any) -> CryptoDepsModule:
        return CryptoDepsModule(
            kms=MockKeyManagement(), directory=StaticKeyDirectory(KeyRef(key_id="cmk")), **kwargs
        )

    @pytest.mark.parametrize(
        "kwargs",
        [
            {"floor_refresh": timedelta(seconds=30)},
            {"floor_record": True, "floor_refresh": timedelta(0)},
            {"floor_record": True, "max_grant": timedelta(0)},
        ],
        ids=["refresh-without-record", "zero-refresh", "zero-ceiling"],
    )
    def test_a_malformed_option_is_refused(self, kwargs: dict[str, Any]) -> None:
        with pytest.raises(CoreException) as caught:
            self._module(**kwargs)

        assert _code(caught) == "core.crypto.policy_declaration"

    def test_without_the_record_nothing_is_registered(self) -> None:
        deps = self._module()()

        assert not deps.exists(SecurityFloorDepKey)


class TestTheStartupStep:
    def test_it_runs_after_every_client_the_plan_starts(self, state: MockState) -> None:
        pool = LifecycleStep(id="pool", provides=("x.client",))

        runtime = _runtime(state, lifecycle_steps=(pool,))

        assert runtime.lifecycle.graph.waves == (
            ("pool",),
            (SECURITY_FLOOR_STEP,),
            (READER_FLOOR_STEP,),
        )

    def test_with_no_catalogued_spec_no_step_reads_the_floor_and_the_posture_says_so(
        self, state: MockState
    ) -> None:
        runtime = _runtime(state, specs=False)

        assert SECURITY_FLOOR_STEP not in runtime.lifecycle.graph.steps

        (floor,) = [
            c for c in runtime.deps.lifecycle_contributors if isinstance(c, SecurityFloorState)
        ]
        findings = floor.startup_expectations(None, runtime.lifecycle, runtime.deps.framework_specs)  # type: ignore[attr-defined]
        assert [(f.target, f.rule) for f in findings] == [
            (
                "security_floor",
                "the security floor spec is not catalogued, so nothing reads the persisted floor",
            )
        ]

    def test_in_production_the_finding_refuses_and_an_exemption_accepts_it(
        self, state: MockState
    ) -> None:
        with pytest.raises(CoreException) as caught:
            _runtime(state, specs=False, posture=_posture())

        assert _code(caught) == POSTURE_REFUSED
        assert "security_floor" in caught.value.summary

        exempt = (Exempt(target="security_floor", reason="floor declared in the environment"),)
        _runtime(state, specs=False, posture=_posture(exempt=exempt))

    async def test_an_exemption_naming_the_floor_does_not_lift_a_refusal(
        self, state: MockState
    ) -> None:
        await _at(state, 3)
        exempt = (Exempt(target="security_floor", reason="trying"),)
        runtime = _runtime(state, epoch=2, posture=_posture(exempt=exempt))

        with pytest.raises(CoreException) as caught:
            async with runtime.scope():
                pass

        assert _code(caught) == "core.crypto.policy_below_floor"

    async def test_a_tenant_aware_floor_route_is_refused(self, state: MockState) -> None:
        routes = {"security_floor": MockRouteConfig(tenant_aware=True)}

        with pytest.raises(CoreException) as caught:
            async with _runtime(state, routes=routes).scope():
                pass

        assert _code(caught) == "tenant_global_required"

    @pytest.mark.parametrize("production", [False, True], ids=["no-posture", "production"])
    async def test_no_record_boots_uninitialized_and_reports_it(
        self, state: MockState, production: bool
    ) -> None:
        posture = _posture() if production else None

        async with _run(_runtime(state, posture=posture)) as (_, floor):
            assert (floor.status, floor.epoch) == ("uninitialized", 0)

    async def test_no_record_under_a_declared_floor_is_refused(self, state: MockState) -> None:
        with pytest.raises(CoreException) as caught:
            async with _runtime(state, declared=3).scope():
                pass

        assert _code(caught) == "core.crypto.floor_record_missing"

    async def test_the_refresh_loop_needs_a_long_running_runtime(self, state: MockState) -> None:
        with pytest.raises(CoreException):
            _runtime(state, refresh=timedelta(seconds=30))


class TestInitAndRaise:
    async def test_init_then_raise(self, state: MockState) -> None:
        audit = _Audit()

        async with _run(_runtime(state, epoch=3, audit=audit)) as (ctx, floor):
            with _operator(ctx):
                first = await init_security_floor(ctx, floor, reason="first")
                raised = await raise_security_floor(ctx, floor, to=3, reason="incident 42")

                with pytest.raises(CoreException) as caught:
                    await init_security_floor(ctx, floor, reason="again")

        assert (first.epoch, raised.epoch, raised.raised_by) == (0, 3, _OPERATOR)
        assert _code(caught) == "core.crypto.floor_record_exists"
        assert [(e.action, e.actor_id, e.metadata["epoch"]) for e in audit.entries] == [
            ("crypto.security_floor.raise", _OPERATOR, 3)
        ]

    @pytest.mark.parametrize(
        ("to", "code"),
        [
            (3, "core.crypto.floor_regression"),
            (2, "core.crypto.floor_regression"),
            (4, "core.crypto.floor_ahead_of_policy"),
            (None, "core.crypto.floor_input_invalid"),
        ],
    )
    async def test_a_raise_that_does_not_raise_is_refused(
        self, state: MockState, to: int | None, code: str
    ) -> None:
        await _at(state, 3)

        async with _run(_runtime(state, epoch=3)) as (ctx, floor):
            with pytest.raises(CoreException) as caught:
                await raise_security_floor(ctx, floor, to=to, reason="again")

        assert _code(caught) == code

    async def test_a_withdrawal_alone_keeps_the_epoch(self, state: MockState) -> None:
        await _at(state, 3)

        async with _run(_runtime(state, epoch=3)) as (ctx, floor):
            record = await raise_security_floor(
                ctx, floor, to=None, withdraw=[("issue", _GCM)], reason="weak suite"
            )

        assert (record.epoch, record.withdrawn) == (3, {"issue": [_GCM]})

    async def test_a_store_behind_the_process_refuses_a_target_below_the_floor_held(
        self, state: MockState
    ) -> None:
        await _at(state, 3)

        async with _run(_runtime(state, epoch=5)) as (ctx, floor):
            floor.observe(floor_record(5), now=utcnow())  # seen before the store went back to 3

            with pytest.raises(CoreException) as caught:
                await raise_security_floor(ctx, floor, to=4, reason="again")

        assert _code(caught) == "core.crypto.floor_regression"

    async def test_a_withdrawal_written_to_a_store_behind_restores_the_floor_held(
        self, state: MockState
    ) -> None:
        await _at(state, 3)
        audit = _Audit()

        async with _run(_runtime(state, epoch=5, audit=audit)) as (ctx, floor):
            floor.observe(floor_record(5, withdrawn={"read": [_CHACHA]}), now=utcnow())
            record = await raise_security_floor(
                ctx, floor, to=None, withdraw=[("issue", _GCM)], reason="weak suite"
            )

        assert (record.epoch, record.withdrawn) == (5, {"issue": [_GCM], "read": [_CHACHA]})
        assert audit.entries[-1].metadata["epoch"] == 5

    async def test_a_raise_with_no_record_is_refused(self, state: MockState) -> None:
        async with _run(_runtime(state)) as (ctx, floor):
            with pytest.raises(CoreException) as caught:
                await raise_security_floor(ctx, floor, to=3, reason="x")

        assert _code(caught) == "core.crypto.floor_record_missing"

    async def test_two_raises_from_one_read_and_exactly_one_wins(
        self, state: MockState, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        await _at(state, 3)

        async with _run(_runtime(state, epoch=5)) as (ctx, floor):
            stale = await read_floor_record(ctx, "security_epoch")

            async def _read_before_either_wrote(ctx: ExecutionContext) -> Any:
                return stale

            monkeypatch.setattr(floor_exec, "_require_record", _read_before_either_wrote)
            results = await asyncio.gather(
                raise_security_floor(ctx, floor, to=4, reason="a"),
                raise_security_floor(ctx, floor, to=5, reason="b"),
                return_exceptions=True,
            )
            monkeypatch.undo()
            held = await read_floor_record(ctx, "security_epoch")

        lost = [r for r in results if isinstance(r, CoreException)]
        assert len(lost) == 1 and lost[0].code == "revision_mismatch"
        assert held is not None and held.epoch in (4, 5)

    async def test_a_lost_revision_race_leaves_no_allowed_audit_row(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        store = sqlite_store(
            tmp_path,
            documents=["security_floor", "audit_events"],
            extra=AuditDepsModule(tx_route=TX)(),
        )
        floor = SecurityFloorState(policy_epoch=4)

        try:
            with _operator(store.ctx):
                await init_security_floor(store.ctx, floor, reason="first")
                stale = await read_floor_record(store.ctx, "security_epoch")
                assert stale is not None
                await raise_security_floor(store.ctx, floor, to=3, reason="winner")

                async def _stale(ctx: ExecutionContext) -> Any:
                    return stale

                monkeypatch.setattr(floor_exec, "_require_record", _stale)

                with pytest.raises(CoreException) as caught:
                    await raise_security_floor(store.ctx, floor, to=4, reason="loser")

                monkeypatch.undo()

                assert _code(caught) == "revision_mismatch"
                rows = list((await store.ctx.doc.query(audit_record_spec()).find_many()).hits)

        finally:
            await store.close()

        assert [(r.action, r.outcome, r.metadata["epoch"]) for r in rows] == [
            ("crypto.security_floor.raise", AuditOutcome.ALLOWED, 3)
        ]

    async def test_a_separate_audit_client_fails_closed_before_the_floor_write(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        floor_client = SqliteClient(directory=tmp_path / "floor")
        audit_client = SqliteClient(directory=tmp_path / "audit")
        kms = LockableKeyManagement()
        kms.unlock(dict(MASTER))
        audit_documents = ConfigurableSqliteDocument(client=audit_client, store="audit")
        ctx = context_from_deps(
            CryptoDepsModule(kms=kms, directory=StaticKeyDirectory(KeyRef(key_id="k1")))(),
            SqliteDepsModule(
                client=floor_client,
                store="floor",
                documents=["security_floor"],
                tx=(),
            )(),
            routed_constant(
                frozenset({"audit_events"}),
                bindings=[
                    (DocumentQueryDepKey, audit_documents),
                    (DocumentCommandDepKey, audit_documents),
                ],
            ),
            routed_constant(
                frozenset({"audit_tx"}),
                bindings=[
                    (
                        TransactionManagerDepKey,
                        ConfigurableSqliteTx(client=audit_client, store="audit"),
                    )
                ],
            ),
            AuditDepsModule(tx_route="audit_tx")(),
        )
        floor = SecurityFloorState(policy_epoch=4)
        original = SqliteTxManager.transaction

        @asynccontextmanager
        async def failing_commit(
            self: SqliteTxManager,
            *,
            read_only: bool = False,
            isolation: Any = None,
        ) -> AsyncIterator[None]:
            is_root = not self.file.in_transaction()
            async with original(self, read_only=read_only, isolation=isolation):
                yield
                if is_root:
                    raise RuntimeError("simulated audit commit failure")

        try:
            with _operator(ctx):
                await init_security_floor(ctx, floor, reason="first")
                monkeypatch.setattr(SqliteTxManager, "transaction", failing_commit)

                caught: BaseException | None = None

                try:
                    await raise_security_floor(ctx, floor, to=3, reason="raise")
                except BaseException as error:
                    caught = error
                finally:
                    monkeypatch.undo()

                record = await read_floor_record(ctx, "security_epoch")
                rows = list((await ctx.doc.query(audit_record_spec()).find_many()).hits)

            assert isinstance(caught, CoreException), (
                f"the floor write must fail closed; got {caught!r}; "
                f"floor epoch={record.epoch if record else None}, audit rows={len(rows)}"
            )
            assert caught.code == "core.tx.not_enlisted"
            assert record is not None and record.epoch == 0
            assert rows == []

        finally:
            await floor_client.close()
            await audit_client.close()

    async def test_a_nested_raise_under_another_clients_transaction_fails_closed(
        self, tmp_path: Path
    ) -> None:
        floor_client = SqliteClient(directory=tmp_path / "floor")
        audit_client = SqliteClient(directory=tmp_path / "audit")
        kms = LockableKeyManagement()
        kms.unlock(dict(MASTER))
        audit_documents = ConfigurableSqliteDocument(client=audit_client, store="audit")
        ctx = context_from_deps(
            CryptoDepsModule(kms=kms, directory=StaticKeyDirectory(KeyRef(key_id="k1")))(),
            SqliteDepsModule(
                client=floor_client,
                store="floor",
                documents=["security_floor"],
                tx=["floor_tx"],
            )(),
            routed_constant(
                frozenset({"audit_events"}),
                bindings=[
                    (DocumentQueryDepKey, audit_documents),
                    (DocumentCommandDepKey, audit_documents),
                ],
            ),
            routed_constant(
                frozenset({"audit_tx"}),
                bindings=[
                    (
                        TransactionManagerDepKey,
                        ConfigurableSqliteTx(client=audit_client, store="audit"),
                    )
                ],
            ),
            AuditDepsModule(tx_route="audit_tx")(),
        )
        floor = SecurityFloorState(policy_epoch=4)

        try:
            with _operator(ctx):
                await init_security_floor(ctx, floor, reason="first")
                caught: BaseException | None = None

                try:
                    async with ctx.tx_ctx.scope("floor_tx"):
                        await raise_security_floor(ctx, floor, to=3, reason="raise")
                        raise RuntimeError("rollback outer transaction")
                except BaseException as error:
                    caught = error

                record = await read_floor_record(ctx, "security_epoch")
                rows = list((await ctx.doc.query(audit_record_spec()).find_many()).hits)

            assert isinstance(caught, CoreException), (
                f"a nested floor write must fail closed; got {caught!r}; "
                f"floor epoch={record.epoch if record else None}, "
                f"audit rows={[(r.action, r.outcome) for r in rows]}"
            )
            assert caught.code == "core.tx.not_enlisted"
            assert record is not None and record.epoch == 0
            assert rows == []

        finally:
            await floor_client.close()
            await audit_client.close()

    async def test_a_nested_raise_inside_the_shared_transaction_rolls_back_together(
        self, tmp_path: Path
    ) -> None:
        store = sqlite_store(
            tmp_path,
            documents=["security_floor", "audit_events"],
            extra=AuditDepsModule(tx_route=TX)(),
        )
        floor = SecurityFloorState(policy_epoch=4)

        try:
            with _operator(store.ctx):
                await init_security_floor(store.ctx, floor, reason="first")

                with pytest.raises(RuntimeError, match="rollback outer transaction"):
                    async with store.ctx.tx_ctx.scope(TX):
                        await raise_security_floor(store.ctx, floor, to=3, reason="raise")
                        raise RuntimeError("rollback outer transaction")

                record = await read_floor_record(store.ctx, "security_epoch")
                rows = list((await store.ctx.doc.query(audit_record_spec()).find_many()).hits)

            assert record is not None and record.epoch == 0
            assert rows == []

        finally:
            await store.close()

    async def test_a_caught_lost_revision_race_in_a_nested_transaction_leaves_no_allowed_row(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        store = sqlite_store(
            tmp_path,
            documents=["security_floor", "audit_events"],
            extra=AuditDepsModule(tx_route=TX)(),
        )
        floor = SecurityFloorState(policy_epoch=4)

        try:
            with _operator(store.ctx):
                await init_security_floor(store.ctx, floor, reason="first")
                stale = await read_floor_record(store.ctx, "security_epoch")
                assert stale is not None
                await raise_security_floor(store.ctx, floor, to=3, reason="winner")

                async def _stale(ctx: ExecutionContext) -> Any:
                    return stale

                monkeypatch.setattr(floor_exec, "_require_record", _stale)

                async with store.ctx.tx_ctx.scope(TX):
                    with pytest.raises(CoreException) as caught:
                        await raise_security_floor(store.ctx, floor, to=4, reason="loser")

                    assert _code(caught) == "revision_mismatch"

                monkeypatch.undo()

                record = await read_floor_record(store.ctx, "security_epoch")
                rows = list((await store.ctx.doc.query(audit_record_spec()).find_many()).hits)

            assert record is not None and record.epoch == 3
            assert [(r.action, r.outcome, r.metadata["epoch"]) for r in rows] == [
                ("crypto.security_floor.raise", AuditOutcome.ALLOWED, 3)
            ]

        finally:
            await store.close()

    async def test_a_separate_audit_collection_client_fails_closed_before_any_write(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        floor_client = SqliteClient(directory=tmp_path / "floor")
        audit_client = SqliteClient(directory=tmp_path / "audit")
        kms = LockableKeyManagement()
        kms.unlock(dict(MASTER))
        audit_documents = ConfigurableSqliteDocument(client=audit_client, store="audit")
        ctx = context_from_deps(
            CryptoDepsModule(kms=kms, directory=StaticKeyDirectory(KeyRef(key_id="k1")))(),
            SqliteDepsModule(
                client=floor_client,
                store="floor",
                documents=["security_floor"],
                tx=["floor_tx"],
            )(),
            routed_constant(
                frozenset({"audit_events"}),
                bindings=[
                    (DocumentQueryDepKey, audit_documents),
                    (DocumentCommandDepKey, audit_documents),
                ],
            ),
            AuditDepsModule(tx_route="floor_tx")(),
        )
        floor = SecurityFloorState(policy_epoch=4)

        try:
            with _operator(ctx):
                await init_security_floor(ctx, floor, reason="first")
                stale = await read_floor_record(ctx, "security_epoch")
                assert stale is not None
                await floor_exec._write(  # pyright: ignore[reportPrivateUsage]
                    ctx, "security_epoch", stale, epoch=3, reason="winner"
                )

                async def _stale(ctx: ExecutionContext) -> Any:
                    return stale

                monkeypatch.setattr(floor_exec, "_require_record", _stale)
                caught: BaseException | None = None

                try:
                    await raise_security_floor(ctx, floor, to=4, reason="loser")
                except BaseException as error:
                    caught = error
                finally:
                    monkeypatch.undo()

                record = await read_floor_record(ctx, "security_epoch")
                rows = list((await ctx.doc.query(audit_record_spec()).find_many()).hits)

            assert isinstance(caught, CoreException), (
                f"the audit collection client must be checked; got {caught!r}; "
                f"floor epoch={record.epoch if record else None}, "
                f"audit rows={[(r.action, r.outcome, r.metadata.get('epoch')) for r in rows]}"
            )
            assert caught.code == "core.tx.not_enlisted"
            assert record is not None and record.epoch == 3
            assert rows == []

        finally:
            await floor_client.close()
            await audit_client.close()

    async def test_a_floor_store_that_cannot_report_enlistment_fails_closed(self) -> None:
        ctx = context_from_deps(
            MockDepsModule(state=MockState(), transactions="journal")(),
            AuditDepsModule(tx_route="mock")(),
        )
        floor = SecurityFloorState(policy_epoch=4)

        with _operator(ctx):
            await init_security_floor(ctx, floor, reason="first")
            caught: BaseException | None = None

            try:
                await raise_security_floor(ctx, floor, to=3, reason="raise")
            except BaseException as error:
                caught = error

            record = await read_floor_record(ctx, "security_epoch")
            rows = list((await ctx.doc.query(audit_record_spec()).find_many()).hits)

        assert isinstance(caught, CoreException), (
            f"an unreportable floor store must fail closed; got {caught!r}; "
            f"floor epoch={record.epoch if record else None}, audit rows={len(rows)}"
        )
        assert caught.code == "core.tx.not_enlisted"
        assert record is not None and record.epoch == 0
        assert rows == []

    async def test_a_non_reporting_floor_and_audit_store_on_one_client_proceed(
        self, tmp_path: Path
    ) -> None:
        client = SqliteClient(directory=tmp_path)
        kms = LockableKeyManagement()
        kms.unlock(dict(MASTER))
        documents = ConfigurableSqliteDocument(client=client, store="state")

        def unreportable(ctx: ExecutionContext, spec: Any) -> Any:
            return _NoEnlistmentReport(documents(ctx, spec))

        ctx = context_from_deps(
            CryptoDepsModule(kms=kms, directory=StaticKeyDirectory(KeyRef(key_id="k1")))(),
            routed_constant(
                frozenset({"security_floor", "audit_events"}),
                bindings=[
                    (DocumentQueryDepKey, unreportable),
                    (DocumentCommandDepKey, unreportable),
                ],
            ),
            routed_constant(
                frozenset({"main"}),
                bindings=[
                    (
                        TransactionManagerDepKey,
                        ConfigurableSqliteTx(client=client, store="state"),
                    )
                ],
            ),
            AuditDepsModule(tx_route="main")(),
        )
        floor = SecurityFloorState(policy_epoch=4)

        try:
            with _operator(ctx):
                await init_security_floor(ctx, floor, reason="first")
                caught: BaseException | None = None

                try:
                    await raise_security_floor(ctx, floor, to=3, reason="raise")
                except BaseException as error:
                    caught = error

                record = await read_floor_record(ctx, "security_epoch")
                rows = list((await ctx.doc.query(audit_record_spec()).find_many()).hits)

            assert caught is None, (
                f"a non-reporting store on the transaction's client must proceed; "
                f"got {caught!r}; floor epoch={record.epoch if record else None}, "
                f"audit rows={len(rows)}"
            )
            assert record is not None and record.epoch == 3
            assert [(r.action, r.outcome, r.metadata["epoch"]) for r in rows] == [
                ("crypto.security_floor.raise", AuditOutcome.ALLOWED, 3)
            ]

        finally:
            await client.close()

    async def test_a_non_reporting_floor_store_on_another_client_fails_closed(
        self, tmp_path: Path
    ) -> None:
        floor_client = SqliteClient(directory=tmp_path / "floor")
        audit_client = SqliteClient(directory=tmp_path / "audit")
        kms = LockableKeyManagement()
        kms.unlock(dict(MASTER))
        floor_documents = ConfigurableSqliteDocument(client=floor_client, store="floor")
        audit_documents = ConfigurableSqliteDocument(client=audit_client, store="audit")

        def unreportable_floor(ctx: ExecutionContext, spec: Any) -> Any:
            return _NoEnlistmentReport(floor_documents(ctx, spec))

        def unreportable_audit(ctx: ExecutionContext, spec: Any) -> Any:
            return _NoEnlistmentReport(audit_documents(ctx, spec))

        ctx = context_from_deps(
            CryptoDepsModule(kms=kms, directory=StaticKeyDirectory(KeyRef(key_id="k1")))(),
            routed_constant(
                frozenset({"security_floor"}),
                bindings=[
                    (DocumentQueryDepKey, unreportable_floor),
                    (DocumentCommandDepKey, unreportable_floor),
                ],
            ),
            routed_constant(
                frozenset({"audit_events"}),
                bindings=[
                    (DocumentQueryDepKey, unreportable_audit),
                    (DocumentCommandDepKey, unreportable_audit),
                ],
            ),
            routed_constant(
                frozenset({"audit_tx"}),
                bindings=[
                    (
                        TransactionManagerDepKey,
                        ConfigurableSqliteTx(client=audit_client, store="audit"),
                    )
                ],
            ),
            AuditDepsModule(tx_route="audit_tx")(),
        )
        floor = SecurityFloorState(policy_epoch=4)

        try:
            with _operator(ctx):
                await init_security_floor(ctx, floor, reason="first")
                caught: BaseException | None = None

                try:
                    await raise_security_floor(ctx, floor, to=3, reason="raise")
                except BaseException as error:
                    caught = error

                record = await read_floor_record(ctx, "security_epoch")
                rows = list((await ctx.doc.query(audit_record_spec()).find_many()).hits)

            assert isinstance(caught, CoreException), (
                f"a non-reporting floor store on another client must fail closed; "
                f"got {caught!r}; floor epoch={record.epoch if record else None}, "
                f"audit rows={len(rows)}"
            )
            assert caught.code == "core.tx.not_enlisted"
            assert record is not None and record.epoch == 0
            assert rows == []

        finally:
            await floor_client.close()
            await audit_client.close()

    async def test_a_proxy_wrapped_enlisted_manager_proceeds_nested(
        self, tmp_path: Path
    ) -> None:
        client = SqliteClient(directory=tmp_path)
        kms = LockableKeyManagement()
        kms.unlock(dict(MASTER))
        documents = ConfigurableSqliteDocument(client=client, store="state")
        tx_factory = ConfigurableSqliteTx(client=client, store="state")

        def wrapped_manager(ctx: ExecutionContext) -> Any:
            return PortProxy(inner=tx_factory(ctx))

        ctx = context_from_deps(
            CryptoDepsModule(kms=kms, directory=StaticKeyDirectory(KeyRef(key_id="k1")))(),
            routed_constant(
                frozenset({"security_floor", "audit_events"}),
                bindings=[
                    (DocumentQueryDepKey, documents),
                    (DocumentCommandDepKey, documents),
                ],
            ),
            routed_constant(
                frozenset({"main"}),
                bindings=[(TransactionManagerDepKey, wrapped_manager)],
            ),
            AuditDepsModule(tx_route="main")(),
        )
        floor = SecurityFloorState(policy_epoch=4)

        try:
            with _operator(ctx):
                await init_security_floor(ctx, floor, reason="first")
                caught: BaseException | None = None

                async with ctx.tx_ctx.scope("main"):
                    try:
                        await raise_security_floor(ctx, floor, to=3, reason="raise")
                    except BaseException as error:
                        caught = error

                record = await read_floor_record(ctx, "security_epoch")
                rows = list((await ctx.doc.query(audit_record_spec()).find_many()).hits)

            assert caught is None, (
                f"a proxy-wrapped enlisted manager must proceed; got {caught!r}; "
                f"floor epoch={record.epoch if record else None}, audit rows={len(rows)}"
            )
            assert record is not None and record.epoch == 3
            assert [(r.action, r.outcome, r.metadata["epoch"]) for r in rows] == [
                ("crypto.security_floor.raise", AuditOutcome.ALLOWED, 3)
            ]

        finally:
            await client.close()

    async def test_a_read_only_operation_refuses_a_nested_floor_update(
        self, tmp_path: Path
    ) -> None:
        store = sqlite_store(
            tmp_path,
            documents=["security_floor", "audit_events"],
            extra=AuditDepsModule(tx_route=TX)(),
        )
        floor = SecurityFloorState(policy_epoch=4)

        try:
            with _operator(store.ctx):
                await init_security_floor(store.ctx, floor, reason="first")
                caught: BaseException | None = None

                with store.ctx.inv_ctx.bind_read_only():
                    async with store.ctx.tx_ctx.scope(TX):
                        try:
                            await raise_security_floor(store.ctx, floor, to=3, reason="raise")
                        except BaseException as error:
                            caught = error

                record = await read_floor_record(store.ctx, "security_epoch")
                rows = list((await store.ctx.doc.query(audit_record_spec()).find_many()).hits)

            assert isinstance(caught, CoreException), (
                f"a read-only operation must refuse the floor write; got {caught!r}; "
                f"floor epoch={record.epoch if record else None}, audit rows={len(rows)}"
            )
            assert "read-only" in caught.summary
            assert record is not None and record.epoch == 0
            assert rows == []

        finally:
            await store.close()

    async def test_a_nested_floor_write_on_a_no_savepoint_backend_is_refused(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        client = SqliteClient(directory=tmp_path)
        kms = LockableKeyManagement()
        kms.unlock(dict(MASTER))
        documents = ConfigurableSqliteDocument(client=client, store="state")
        tx_factory = ConfigurableSqliteTx(client=client, store="state")

        def no_savepoints(ctx: ExecutionContext) -> Any:
            return _NoSavepointTxManager(tx_factory(ctx))

        ctx = context_from_deps(
            CryptoDepsModule(kms=kms, directory=StaticKeyDirectory(KeyRef(key_id="k1")))(),
            routed_constant(
                frozenset({"security_floor", "audit_events"}),
                bindings=[
                    (DocumentQueryDepKey, documents),
                    (DocumentCommandDepKey, documents),
                ],
            ),
            routed_constant(
                frozenset({"main"}),
                bindings=[(TransactionManagerDepKey, no_savepoints)],
            ),
            AuditDepsModule(tx_route="main")(),
        )
        floor = SecurityFloorState(policy_epoch=4)

        try:
            with _operator(ctx):
                await init_security_floor(ctx, floor, reason="first")
                stale = await read_floor_record(ctx, "security_epoch")
                assert stale is not None
                await raise_security_floor(ctx, floor, to=3, reason="winner")

                async def _stale(ctx: ExecutionContext) -> Any:
                    return stale

                monkeypatch.setattr(floor_exec, "_require_record", _stale)
                caught: BaseException | None = None

                async with ctx.tx_ctx.scope("main"):
                    try:
                        await raise_security_floor(ctx, floor, to=4, reason="loser")
                    except BaseException as error:
                        caught = error

                monkeypatch.undo()
                record = await read_floor_record(ctx, "security_epoch")
                rows = list((await ctx.doc.query(audit_record_spec()).find_many()).hits)

            assert record is not None and record.epoch == 3
            assert [(r.action, r.outcome, r.metadata["epoch"]) for r in rows] == [
                ("crypto.security_floor.raise", AuditOutcome.ALLOWED, 3)
            ], f"caught {caught!r}; rows={rows}"
            assert isinstance(caught, CoreException), (
                f"a nested floor write without savepoints must be refused; got {caught!r}"
            )
            assert "savepoint" in caught.summary

        finally:
            await client.close()

    async def test_a_nested_floor_update_is_observed_through_the_command_port(
        self, tmp_path: Path
    ) -> None:
        store = sqlite_store(
            tmp_path,
            documents=["security_floor", "audit_events"],
            extra=AuditDepsModule(tx_route=TX)(),
        )
        floor = SecurityFloorState(policy_epoch=4)
        seen: list[tuple[str, str | None, Any]] = []

        class _Observer:
            async def around(self, call: Any, nxt: Any) -> Any:
                seen.append((call.op, call.route, asyncio.current_task()))
                return await nxt(call)

        try:
            with _operator(store.ctx):
                await init_security_floor(store.ctx, floor, reason="first")

                with bind_interceptors(_Observer()):
                    async with store.ctx.tx_ctx.scope(TX):
                        async with store.ctx.tx_ctx.scope(TX):
                            outer = asyncio.current_task()
                            written = await raise_security_floor(
                                store.ctx, floor, to=3, reason="raise"
                            )

                record = await read_floor_record(store.ctx, "security_epoch")
                rows = list((await store.ctx.doc.query(audit_record_spec()).find_many()).hits)

            updates = [
                entry
                for entry in seen
                if entry[0] == "update" and entry[1] == "security_floor"
            ]
            assert updates, (
                "a nested floor update must route through the command port; "
                f"observed calls={[(op, route) for op, route, _ in seen]}"
            )
            assert updates[0][2] is outer, "the floor write must run in the caller's task"
            assert written.epoch == 3
            assert record is not None and record.epoch == 3
            assert [(r.action, r.outcome, r.metadata["epoch"]) for r in rows] == [
                ("crypto.security_floor.raise", AuditOutcome.ALLOWED, 3)
            ]

        finally:
            await store.close()

    async def test_a_non_reporting_store_without_a_write_gateway_client_uses_the_manager_client(
        self, tmp_path: Path
    ) -> None:
        client = SqliteClient(directory=tmp_path)
        kms = LockableKeyManagement()
        kms.unlock(dict(MASTER))
        documents = ConfigurableSqliteDocument(client=client, store="state")
        tx_factory = ConfigurableSqliteTx(client=client, store="state")

        def unreportable(ctx: ExecutionContext, spec: Any) -> Any:
            return _ClientlessWriteEnlistmentWrapper(documents(ctx, spec))

        def client_attr_manager(ctx: ExecutionContext) -> Any:
            return _ClientAttrTxManager(tx_factory(ctx))

        ctx = context_from_deps(
            CryptoDepsModule(kms=kms, directory=StaticKeyDirectory(KeyRef(key_id="k1")))(),
            routed_constant(
                frozenset({"security_floor", "audit_events"}),
                bindings=[
                    (DocumentQueryDepKey, unreportable),
                    (DocumentCommandDepKey, unreportable),
                ],
            ),
            routed_constant(
                frozenset({"main"}),
                bindings=[(TransactionManagerDepKey, client_attr_manager)],
            ),
            AuditDepsModule(tx_route="main")(),
        )
        floor = SecurityFloorState(policy_epoch=4)

        try:
            with _operator(ctx):
                await init_security_floor(ctx, floor, reason="first")
                caught: BaseException | None = None

                try:
                    await raise_security_floor(ctx, floor, to=3, reason="raise")
                except BaseException as error:
                    caught = error

                record = await read_floor_record(ctx, "security_epoch")
                rows = list((await ctx.doc.query(audit_record_spec()).find_many()).hits)

            assert caught is None, (
                f"a non-reporting store with a client-bearing manager must proceed; "
                f"got {caught!r}; floor epoch={record.epoch if record else None}, "
                f"audit rows={len(rows)}"
            )
            assert record is not None and record.epoch == 3
            assert [(r.action, r.outcome, r.metadata["epoch"]) for r in rows] == [
                ("crypto.security_floor.raise", AuditOutcome.ALLOWED, 3)
            ]

        finally:
            await client.close()


class TestAcrossCompositions:
    async def test_a_shorter_ceiling_raise_keeps_a_longer_ceiling_grant_across_cold_start(
        self, state: MockState
    ) -> None:
        await _at(state, 3)
        long_ceiling = timedelta(hours=48)

        async with _run(_runtime(state, epoch=3, max_grant=long_ceiling, audit=_Audit())) as (
            ctx,
            floor,
        ):
            with _operator(ctx):
                await grant_recovery(
                    ctx,
                    floor,
                    admit_epoch=1,
                    expires=timedelta(hours=24),
                    verified=True,
                    reason="restore",
                )

            now = utcnow()
            await _seed_grant(
                ctx,
                RecoveryGrant(
                    admit_epoch=2,
                    expires_at=now + timedelta(hours=2),
                    granted_at=now + timedelta(minutes=5),
                    granted_by=_OPERATOR,
                    reason="scheduled",
                ),
            )

        async with _run(_runtime(state, epoch=4, max_grant=timedelta(hours=1), audit=_Audit())) as (
            ctx,
            floor,
        ):
            with _operator(ctx):
                written = await raise_security_floor(ctx, floor, to=4, reason="raise")

        assert sorted(g.reason for g in written.grants) == ["restore", "scheduled"]

        async with _run(_runtime(state, epoch=1, max_grant=long_ceiling)) as (ctx, floor):
            assert not floor.below
            floor.admit("issue", _GCM)

    async def test_a_shorter_ceiling_grant_keeps_a_longer_ceiling_grant_across_refresh(
        self, state: MockState
    ) -> None:
        await _at(state, 3)
        long_ceiling = timedelta(hours=48)

        async with _run(_runtime(state, epoch=3, max_grant=long_ceiling, audit=_Audit())) as (
            ctx,
            floor,
        ):
            with _operator(ctx):
                await grant_recovery(
                    ctx,
                    floor,
                    admit_epoch=1,
                    expires=timedelta(hours=24),
                    verified=True,
                    reason="restore",
                )

        async with _run(_runtime(state, epoch=1, max_grant=long_ceiling)) as (ctx, floor):
            assert not floor.below

            async with _run(
                _runtime(state, epoch=3, max_grant=timedelta(hours=1), audit=_Audit())
            ) as (short_ctx, short_floor):
                with _operator(short_ctx):
                    written = await grant_recovery(
                        short_ctx,
                        short_floor,
                        admit_epoch=2,
                        expires=timedelta(minutes=30),
                        verified=True,
                        reason="short",
                    )

            assert sorted(g.reason for g in written.grants) == ["restore", "short"]
            floor.observe(await read_floor_record(ctx, "security_epoch"), now=utcnow())

            assert not floor.below
            floor.admit("issue", _GCM)


async def _seed_grant(ctx: ExecutionContext, grant: RecoveryGrant) -> None:
    record = await read_floor_record(ctx, "security_epoch")
    assert record is not None
    await ctx.doc.command(security_floor_spec()).update(
        record.id,
        record.rev,
        SecurityFloorUpdate(grants=[*record.grants, grant]),
        merge=False,
    )


class TestAStoreSealedByTheKeyring:
    """SQLite seals each row, and its own key, with the keyring: the floor record there needs the
    keyring's sealing suite to be written and its own suite to be read."""

    @pytest.mark.parametrize("operation", ["issue", "read"])
    async def test_a_withdrawal_the_record_depends_on_is_refused(
        self, tmp_path: Path, operation: str
    ) -> None:
        store = sqlite_store(tmp_path, documents=["security_floor"], extra=audit_deps())
        floor = SecurityFloorState(policy_epoch=3)

        try:
            with _operator(store.ctx):
                await init_security_floor(store.ctx, floor, reason="first")

                with pytest.raises(CoreException) as caught:
                    await raise_security_floor(
                        store.ctx, floor, to=None, withdraw=[(operation, _GCM)], reason="r"
                    )

                assert _code(caught) == "core.crypto.floor_store_dependency"
                assert f"{operation}:{_GCM}" in caught.value.summary
                assert "Rotate the keyring" in caught.value.summary

                # A suite the store does not seal under is withdrawn as on any store.
                written = await raise_security_floor(
                    store.ctx, floor, to=None, withdraw=[(operation, _CHACHA)], reason="r"
                )

            assert written.withdrawn == {operation: [_CHACHA]}

        finally:
            await store.close()

    async def test_a_wrapped_port_still_reports_what_the_record_depends_on(
        self, tmp_path: Path
    ) -> None:
        store = sqlite_store(tmp_path, documents=["security_floor"], extra=audit_deps())
        floor = SecurityFloorState(policy_epoch=3)

        try:
            with _operator(store.ctx):
                await init_security_floor(store.ctx, floor, reason="first")

                # An ambient interceptor hands the store's port out behind a proxy.
                with bind_interceptors(CooperativeInterceptor()):
                    assert not isinstance(
                        store.ctx.doc.query(security_floor_spec()), KeyringSealedStore
                    )

                    with pytest.raises(CoreException) as caught:
                        await raise_security_floor(
                            store.ctx, floor, to=None, withdraw=[("issue", _GCM)], reason="r"
                        )

            assert _code(caught) == "core.crypto.floor_store_dependency"

        finally:
            await store.close()

    async def test_a_held_withdrawal_the_store_needs_stays_out_of_the_write(
        self, tmp_path: Path
    ) -> None:
        store = sqlite_store(tmp_path, documents=["security_floor"], extra=audit_deps())
        floor = SecurityFloorState(policy_epoch=3)
        now = utcnow()
        grant = RecoveryGrant(
            readmit={"read": [_GCM]},
            expires_at=now + timedelta(hours=1),
            granted_at=now,
            granted_by=_OPERATOR,
            reason="restore",
        )

        try:
            with _operator(store.ctx):
                await init_security_floor(store.ctx, floor, reason="first")
                # Seen before the store went back: read of the store's own suite withdrawn
                # under a grant re-admitting it, and read of a suite the store does not need.
                held = floor_record(0, withdrawn={"read": [_GCM, _CHACHA]}, grants=(grant,))
                floor.observe(held, now=now)
                written = await raise_security_floor(
                    store.ctx, floor, to=None, withdraw=[("issue", _CHACHA)], reason="r"
                )

            assert written.withdrawn == {"issue": [_CHACHA], "read": [_CHACHA]}
            assert ("read", _GCM) in floor.withdrawn  # still enforced by this process

        finally:
            await store.close()

    async def test_the_suite_of_the_stores_own_key_stays_needed(self, tmp_path: Path) -> None:
        first = sqlite_store(tmp_path, documents=["security_floor"], extra=audit_deps())

        with _operator(first.ctx):
            await init_security_floor(first.ctx, SecurityFloorState(policy_epoch=3), reason="r")

        await first.close()

        # The keyring moved to ChaCha20-Poly1305; the store's key stays sealed under AES-GCM.
        moved = {"aead": ChaCha20Poly1305Aead(), "required_crypto": CryptoPolicy(name="both")}
        store = sqlite_store(
            tmp_path, documents=["security_floor"], extra=audit_deps(), crypto=moved
        )
        floor = SecurityFloorState(policy_epoch=3)

        try:
            with _operator(store.ctx):
                await raise_security_floor(store.ctx, floor, to=1, reason="rewritten")

                with pytest.raises(CoreException) as caught:
                    await raise_security_floor(
                        store.ctx, floor, to=None, withdraw=[("read", _GCM)], reason="r"
                    )

                assert _code(caught) == "core.crypto.floor_store_dependency"

                written = await raise_security_floor(
                    store.ctx, floor, to=None, withdraw=[("issue", _GCM)], reason="r"
                )

            assert written.withdrawn == {"issue": [_GCM]}

        finally:
            await store.close()

    async def test_a_store_that_does_not_seal_the_record_accepts_it(self, state: MockState) -> None:
        await _at(state, 3, withdraw=(("issue", _GCM), ("read", _GCM)))

        async with _run(_runtime(state, epoch=3)) as (ctx, _):
            record = await read_floor_record(ctx, "security_epoch")

        assert record is not None
        assert record.withdrawn == {"issue": [_GCM], "read": [_GCM]}


class TestGrants:
    async def _grant(self, state: MockState, audit: _Audit | None, **kwargs: Any) -> Any:
        async with _run(_runtime(state, epoch=3, audit=audit)) as (ctx, floor):
            with _operator(ctx):
                return await grant_recovery(
                    ctx,
                    floor,
                    **{"expires": timedelta(hours=1), "verified": True, "reason": "restore"}
                    | kwargs,
                )

    @pytest.mark.parametrize(
        "kwargs",
        [{"verified": False}, {"expires": timedelta(hours=73)}],
        ids=["unverified", "over-the-ceiling"],
    )
    async def test_a_grant_is_refused(self, state: MockState, kwargs: dict[str, Any]) -> None:
        await _at(state, 3)

        with pytest.raises(CoreException) as caught:
            await self._grant(state, _Audit(), admit_epoch=2, **kwargs)

        assert _code(caught) == "core.crypto.floor_grant_refused"

    async def test_a_grant_with_no_audit_sink_is_refused(self, state: MockState) -> None:
        await _at(state, 3)

        with pytest.raises(CoreException) as caught:
            await self._grant(state, None, admit_epoch=2)

        assert _code(caught) == "core.crypto.floor_grant_refused"

    @pytest.mark.parametrize(
        "error",
        [exc.infrastructure("audit store down"), RuntimeError("driver bug")],
        ids=["core", "other"],
    )
    async def test_a_failed_audit_write_refuses_it_and_writes_nothing(
        self, state: MockState, error: Exception
    ) -> None:
        await _at(state, 3)

        with pytest.raises(CoreException) as caught:
            await self._grant(state, _Audit(broken=error), admit_epoch=2)

        assert _code(caught) == "core.crypto.floor_grant_refused"

        async with _run(_runtime(state)) as (ctx, _):
            record = await read_floor_record(ctx, "security_epoch")

        assert record is not None and record.grants == []

    @pytest.mark.parametrize(
        "kwargs",
        [
            {},
            {"admit_epoch": 2, "readmit": [("issue", _GCM)]},
            {"readmit": [("issue", _GCM)]},
            {"admit_epoch": -1},
            {"admit_epoch": 2, "expires": timedelta(0)},
        ],
        ids=["neither", "both", "not-withdrawn", "negative-epoch", "already-expired"],
    )
    async def test_a_malformed_grant_is_refused(
        self, state: MockState, kwargs: dict[str, Any]
    ) -> None:
        await _at(state, 3)

        with pytest.raises(CoreException) as caught:
            await self._grant(state, _Audit(), **kwargs)

        assert _code(caught) == "core.crypto.floor_input_invalid"

    async def test_the_audit_entry_names_the_actor_before_the_grant_counts(
        self, state: MockState
    ) -> None:
        await _at(state, 3)
        audit = _Audit()

        record = await self._grant(state, audit, admit_epoch=2)

        assert [(e.action, e.actor_id, e.metadata["admit_epoch"]) for e in audit.entries] == [
            ("crypto.security_floor.grant", _OPERATOR, 2)
        ]
        assert [g.granted_by for g in record.grants] == [_OPERATOR]

    async def test_a_grant_written_to_a_store_behind_restores_the_floor_held(
        self, state: MockState
    ) -> None:
        await _at(state, 3)

        async with _run(_runtime(state, epoch=5, audit=_Audit())) as (ctx, floor):
            floor.observe(floor_record(5, withdrawn={"issue": [_GCM]}), now=utcnow())

            with _operator(ctx):
                record = await grant_recovery(
                    ctx,
                    floor,
                    readmit=[("issue", _GCM)],  # withdrawn in the floor held, not in the store
                    expires=timedelta(hours=1),
                    verified=True,
                    reason="restore",
                )

        assert (record.epoch, record.withdrawn) == (5, {"issue": [_GCM]})
        assert [g.readmit for g in record.grants] == [{"issue": [_GCM]}]


# ....................... #


class TestTheGate:
    async def test_a_withdrawn_issue_suite_fails_closed_and_reads_continue(
        self, state: MockState
    ) -> None:
        async with _run(_runtime(state, epoch=3)) as (ctx, _):
            sealed = await ctx.deps.provide(KeyringDepKey).encrypt(b"kept", tenant=None)

        await _at(state, 3, withdraw=(("issue", _GCM), ("issue", _GCM_CHUNKED)))

        async with _run(_runtime(state, epoch=3)) as (ctx, _):
            ring = ctx.deps.provide(KeyringDepKey)

            assert await ring.decrypt(sealed, tenant=None) == b"kept"

            for seal in (
                lambda: ring.encrypt(b"x", tenant=None),
                lambda: _drain(ring.encrypt_stream(_chunks(b"x"), tenant=None)),
            ):
                with pytest.raises(CoreException) as caught:
                    await seal()

                assert _code(caught) == "core.crypto.policy_denied"

            with pytest.raises(CoreException):
                ring.encrypt_sync(b"x", tenant=None)

    async def test_a_withdrawn_read_suite_refuses_the_open(self, state: MockState) -> None:
        async with _run(_runtime(state, epoch=3)) as (ctx, _):
            sealed = await ctx.deps.provide(KeyringDepKey).encrypt(b"kept", tenant=None)

        await _at(state, 3, withdraw=(("read", _GCM),))

        async with _run(_runtime(state, epoch=3)) as (ctx, _):
            with pytest.raises(CoreException) as caught:
                await ctx.deps.provide(KeyringDepKey).decrypt(sealed, tenant=None)

        assert _code(caught) == "core.crypto.policy_denied"

    async def test_a_decrypt_snapshot_asks_it_per_value(self, state: MockState) -> None:
        async with _run(_runtime(state, epoch=3)) as (ctx, _):
            sealed = await ctx.deps.provide(KeyringDepKey).encrypt(b"kept", tenant=None)

        await _at(state, 3, withdraw=(("read", _GCM),))
        envelope = unpack_envelope(sealed)

        async with _run(_runtime(state, epoch=3)) as (ctx, _):
            ring = ctx.deps.provide(KeyringDepKey)
            await ring.ensure_unwrapped([envelope], tenant=None)  # a warm-up opens nothing
            frozen = ring.freeze_decryptor([envelope], tenant=None)

            for open_one in (frozen.decrypt_envelope_sync, ring.decrypt_envelope_sync):
                with pytest.raises(CoreException) as caught:
                    open_one(envelope)

                assert _code(caught) == "core.crypto.policy_denied"

    async def test_the_deterministic_cipher_asks_it_too(self, state: MockState) -> None:
        await _at(state, 3, withdraw=(("issue", _SIV),))

        async with _run(_runtime(state, epoch=3, deterministic=True)) as (ctx, _):
            cipher = ctx.deps.provide(DeterministicCipherDepKey)

            with pytest.raises(CoreException) as caught:
                cipher.encrypt(tenant=None, field="email", plaintext=b"a@b")

            assert _code(caught) == "core.crypto.policy_denied"
            cipher.search_variants(tenant=None, field="email", plaintext=b"a@b")

    async def test_a_deterministic_snapshot_asks_it_per_value(self, state: MockState) -> None:
        await _at(state, 3)

        async with _run(_runtime(state, epoch=3, deterministic=True)) as (ctx, floor):
            cipher = ctx.deps.provide(DeterministicCipherDepKey)
            sealed = cipher.encrypt(tenant=None, field="email", plaintext=b"a@b")
            frozen = cipher.freeze_decryptor(None, ["email"])
            await _raise_elsewhere(state, 3, withdraw=(("read", _SIV),))
            floor.observe(await read_floor_record(ctx, "security_epoch"), now=utcnow())

            with pytest.raises(CoreException) as caught:
                frozen.decrypt(tenant=None, field="email", ciphertext=sealed)

            assert _code(caught) == "core.crypto.policy_denied"

    async def test_below_the_floor_every_operation_refuses_and_readiness_is_off(
        self, state: MockState
    ) -> None:
        await _at(state, 3)

        async with _run(_runtime(state, epoch=3)) as (ctx, floor):
            ring = ctx.deps.provide(KeyringDepKey)
            sealed = await ring.encrypt(b"x", tenant=None)
            await _raise_elsewhere(state, 4)
            floor.observe(await read_floor_record(ctx, "security_epoch"), now=utcnow())

            for operation in (
                lambda: ring.encrypt(b"x", tenant=None),
                lambda: ring.decrypt(sealed, tenant=None),
            ):
                with pytest.raises(CoreException) as caught:
                    await operation()

                assert _code(caught) == "core.crypto.policy_below_floor"

            status, body = await evaluate_readiness(ctx, {"security_floor": SecurityFloorDepKey})

        assert status == 503
        assert body["checks"]["security_floor"]["ok"] is False

    @pytest.mark.parametrize("path", ["encrypt", "decrypt", "decrypt_unscoped"])
    async def test_a_withdrawal_while_its_key_is_out_refuses_the_call(self, path: str) -> None:
        floor = SecurityFloorState(policy_epoch=3)
        floor.apply(floor_record(3), now=utcnow())
        kms = _GatedKms()
        ring = Keyring(
            kms=kms,
            aead=AesGcmAead(),
            directory=StaticKeyDirectory(KeyRef(key_id="cmk")),
            floor=floor,
        )
        kms.release.set()
        sealed = await ring.encrypt(b"x", tenant=None)
        ring.purge()  # the next call goes to the KMS
        kms.reached.clear()
        kms.release.clear()
        calls = {
            "encrypt": lambda: ring.encrypt(b"x", tenant=None),
            "decrypt": lambda: ring.decrypt(sealed, tenant=None),
            "decrypt_unscoped": lambda: ring.decrypt_unscoped(sealed),
        }
        pending = asyncio.create_task(calls[path]())
        await kms.reached.wait()

        # The revoke this withdrawal runs sends the call to the KMS once more; it still refuses.
        operation = "issue" if path == "encrypt" else "read"
        assert floor.observe(floor_record(3, withdrawn={operation: [_GCM]}), now=utcnow())
        kms.release.set()

        with pytest.raises(CoreException) as caught:
            await pending

        assert _code(caught) == "core.crypto.policy_denied"

    async def test_a_batch_started_after_a_grant_ended_refuses_its_values(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        floor = SecurityFloorState(policy_epoch=2)  # no refresh: only an operation sees the end
        floor.apply(floor_record(3, grants=(epoch_grant(2),)), now=utcnow())
        ring = Keyring(
            kms=MockKeyManagement(),
            aead=AesGcmAead(),
            directory=StaticKeyDirectory(KeyRef(key_id="cmk")),
            floor=floor,
        )
        envelope = unpack_envelope(await ring.encrypt(b"kept", tenant=None))
        advance_floor_clock(monkeypatch, timedelta(hours=2))

        # As a gateway reads a large batch: warm, then snapshot on the loop, then offload.
        await ring.ensure_unwrapped([envelope], tenant=None)
        frozen = ring.freeze_decryptor([envelope], tenant=None)

        with pytest.raises(CoreException) as caught:
            frozen.decrypt_envelope_sync(envelope)

        assert _code(caught) == "core.crypto.policy_below_floor"

    async def test_a_batch_after_an_issue_grant_ended_still_reads(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        now = utcnow()
        grant = RecoveryGrant(
            readmit={"issue": [_GCM]},
            expires_at=now + timedelta(hours=1),
            granted_at=now,
            granted_by=_OPERATOR,
            reason="restore",
        )
        floor = SecurityFloorState(policy_epoch=3)
        floor.apply(floor_record(3, withdrawn={"issue": [_GCM]}, grants=(grant,)), now=now)
        ring = Keyring(
            kms=MockKeyManagement(),
            aead=AesGcmAead(),
            directory=StaticKeyDirectory(KeyRef(key_id="cmk")),
            floor=floor,
        )
        envelope = unpack_envelope(await ring.encrypt(b"kept", tenant=None))
        advance_floor_clock(monkeypatch, timedelta(hours=2))

        # As a gateway reads a large batch: warm, then snapshot with no await between.
        await ring.ensure_unwrapped([envelope], tenant=None)
        frozen = ring.freeze_decryptor([envelope], tenant=None)

        assert frozen.decrypt_envelope_sync(envelope) == b"kept"  # read was never withdrawn

    @pytest.mark.parametrize(
        ("readmits", "code"),
        [
            (None, "core.crypto.policy_below_floor"),
            ("read", "core.crypto.policy_denied"),
            ("issue", None),
        ],
    )
    async def test_a_grant_that_ends_while_a_batch_warms_is_judged_ended(
        self, readmits: str | None, code: str | None, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        now = utcnow()

        if readmits is None:  # an epoch grant
            floor = SecurityFloorState(policy_epoch=2)  # no refresh: only an operation sees the end
            floor.apply(floor_record(3, grants=(epoch_grant(2),)), now=utcnow())

        else:
            grant = RecoveryGrant(
                readmit={readmits: [_GCM]},
                expires_at=now + timedelta(hours=1),
                granted_at=now,
                granted_by=_OPERATOR,
                reason="restore",
            )
            floor = SecurityFloorState(policy_epoch=3)
            floor.apply(floor_record(3, withdrawn={readmits: [_GCM]}, grants=(grant,)), now=now)

        kms = _GatedKms()
        ring = Keyring(
            kms=kms,
            aead=AesGcmAead(),
            directory=StaticKeyDirectory(KeyRef(key_id="cmk")),
            floor=floor,
        )
        kms.release.set()
        envelope = unpack_envelope(await ring.encrypt(b"kept", tenant=None))
        ring.purge()  # the warm-up goes to the KMS
        kms.reached.clear()
        kms.release.clear()
        warming = asyncio.create_task(ring.ensure_unwrapped([envelope], tenant=None))
        await kms.reached.wait()
        advance_floor_clock(monkeypatch, timedelta(hours=2))  # ends while the KMS call is out
        kms.release.set()
        await warming
        frozen = ring.freeze_decryptor([envelope], tenant=None)

        if code is None:  # read was never withdrawn: the keys are warm again
            assert frozen.decrypt_envelope_sync(envelope) == b"kept"
            return

        with pytest.raises(CoreException) as caught:
            frozen.decrypt_envelope_sync(envelope)

        assert _code(caught) == code

    @pytest.mark.parametrize("path", ["encrypt_stream", "decrypt_stream", "open_frame"])
    async def test_a_grant_that_ends_mid_stream_stops_it_at_the_next_chunk(
        self, path: str, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        floor = SecurityFloorState(policy_epoch=2)  # no refresh: only an operation sees the end
        floor.apply(floor_record(3, grants=(epoch_grant(2),)), now=utcnow())
        ring = Keyring(
            kms=MockKeyManagement(),
            aead=AesGcmAead(),
            directory=StaticKeyDirectory(KeyRef(key_id="cmk")),
            floor=floor,
        )
        pieces = [
            p
            async for p in ring.encrypt_stream(_chunks(b"a", b"b", b"c"), tenant=None, chunk_size=1)
        ]
        header, frames = pieces[0], [parse_frame(p, 0)[0] for p in pieces[1:]]

        if path == "open_frame":
            opener = await ring.open_chunked_stream(header)
            opener.open_frame(0, frames[0])
            advance_floor_clock(monkeypatch, timedelta(hours=2))

            with pytest.raises(CoreException) as caught:
                opener.open_frame(1, frames[1])

        else:
            stream = (
                ring.encrypt_stream(_chunks(b"a", b"b", b"c"), tenant=None, chunk_size=1)
                if path == "encrypt_stream"
                else ring.decrypt_stream(_chunks(*pieces))
            )
            await anext(stream)
            await anext(stream)
            advance_floor_clock(monkeypatch, timedelta(hours=2))

            with pytest.raises(CoreException) as caught:
                await anext(stream)

        assert _code(caught) == "core.crypto.key_revoked"

    @pytest.mark.parametrize("path", ["decrypt_stream", "open_chunked_stream"])
    async def test_an_ended_issue_grant_does_not_revoke_the_first_chunked_read(
        self, path: str, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        now = utcnow()
        grant = RecoveryGrant(
            readmit={"issue": [_GCM]},
            expires_at=now + timedelta(hours=1),
            granted_at=now,
            granted_by=_OPERATOR,
            reason="restore",
        )
        floor = SecurityFloorState(policy_epoch=3)
        floor.apply(floor_record(3, withdrawn={"issue": [_GCM]}, grants=(grant,)), now=now)
        ring = Keyring(
            kms=MockKeyManagement(),
            aead=AesGcmAead(),
            directory=StaticKeyDirectory(KeyRef(key_id="cmk")),
            floor=floor,
        )
        pieces = [
            p
            async for p in ring.encrypt_stream(_chunks(b"a", b"b"), tenant=None, chunk_size=1)
        ]
        advance_floor_clock(monkeypatch, timedelta(hours=2))

        if path == "decrypt_stream":
            for _ in range(2):
                chunks = [c async for c in ring.decrypt_stream(_chunks(*pieces))]

                assert b"".join(chunks) == b"ab"

        else:
            header, frames = pieces[0], [parse_frame(p, 0)[0] for p in pieces[1:]]

            for _ in range(2):
                opener = await ring.open_chunked_stream(header)

                assert b"".join(
                    opener.open_frame(index, frame) for index, frame in enumerate(frames)
                ) == b"ab"


class _GatedKms:
    """The mock KMS, holding each call until :attr:`release` is set."""

    def __init__(self) -> None:
        self.inner = MockKeyManagement()
        self.reached = asyncio.Event()
        self.release = asyncio.Event()

    async def generate_data_key(self, key_ref: KeyRef) -> Any:
        self.reached.set()
        await self.release.wait()

        return await self.inner.generate_data_key(key_ref)

    async def unwrap_data_key(self, *, wrapped: bytes, key_ref: KeyRef) -> bytes:
        self.reached.set()
        await self.release.wait()

        return await self.inner.unwrap_data_key(wrapped=wrapped, key_ref=key_ref)


async def _raise_elsewhere(
    state: MockState, epoch: int, *, withdraw: tuple[tuple[str, str], ...] = ()
) -> None:
    """Raise the record from another process, one running *epoch*."""

    async with _run(_runtime(state, epoch=max(epoch, 3))) as (ctx, floor):
        await raise_security_floor(
            ctx, floor, to=epoch if epoch > floor.epoch else None, withdraw=withdraw, reason="r"
        )


async def _chunks(*parts: bytes) -> AsyncIterator[bytes]:
    for part in parts:
        yield part


async def _drain(stream: AsyncIterator[bytes]) -> None:
    async for _ in stream:
        pass


# ....................... #


class TestRefresh:
    async def test_a_raise_reaches_a_running_process_and_revokes_its_keyring(
        self, state: MockState
    ) -> None:
        await _at(state, 3)
        runtime = _runtime(
            state,
            epoch=4,
            refresh=timedelta(milliseconds=10),
            deployment=DeploymentProfile.SINGLE_PROCESS,
        )

        async with runtime.scope():
            ctx = runtime.get_context()
            floor: SecurityFloorState = ctx.deps.provide(SecurityFloorDepKey)
            ring = ctx.deps.provide(KeyringDepKey)
            assert SECURITY_FLOOR_REFRESH_STEP in runtime.lifecycle.graph.steps

            await _raise_elsewhere(state, 4)
            await _until(lambda: floor.revision == 1)

            assert (floor.epoch, ring.stats().revocations) == (4, 1)

            await _raise_elsewhere(state, 4, withdraw=(("issue", _GCM),))
            await _until(lambda: floor.revision == 2)

            with pytest.raises(CoreException):
                await ring.encrypt(b"x", tenant=None)

    async def test_a_store_rolled_back_under_it_leaves_its_floor(self, state: MockState) -> None:
        await _at(state, 3)
        runtime = _runtime(
            state,
            epoch=3,
            refresh=timedelta(milliseconds=10),
            deployment=DeploymentProfile.SINGLE_PROCESS,
        )

        async with runtime.scope():
            floor = runtime.get_context().deps.provide(SecurityFloorDepKey)
            state.clear()  # the store restored from a backup taken before the record
            await asyncio.sleep(0.05)

            assert (floor.epoch, floor.revision, floor.below) == (3, 0, False)

    async def test_a_failed_read_keeps_the_floor_and_the_loop(
        self, state: MockState, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        await _at(state, 3)
        read = floor_exec.read_floor_record
        failures: list[int] = []

        async def _flaky(ctx: Any, name: str) -> Any:
            if len(failures) < 2:
                failures.append(1)
                raise exc.infrastructure("store down")

            return await read(ctx, name)

        runtime = _runtime(
            state,
            epoch=4,
            refresh=timedelta(milliseconds=10),
            deployment=DeploymentProfile.SINGLE_PROCESS,
        )

        async with runtime.scope():
            floor = runtime.get_context().deps.provide(SecurityFloorDepKey)
            monkeypatch.setattr(floor_exec, "read_floor_record", _flaky)
            await _until(lambda: len(failures) == 2)

            assert (floor.epoch, floor.below) == (3, False)

            monkeypatch.setattr(floor_exec, "read_floor_record", read)
            await _raise_elsewhere(state, 4)
            await _until(lambda: floor.revision == 1)

        assert "Security floor refresh failed" in caplog.text


async def _until(condition: Any) -> None:
    for _ in range(400):
        if condition():
            return

        await asyncio.sleep(0.005)

    raise AssertionError("not within 2 s")


# ....................... #


class TestNamedFloors:
    @pytest.mark.parametrize(
        "name", [keyset_floor_name("partners"), migration_floor_name("orders")]
    )
    async def test_each_refuses_a_lower_write_and_touches_nothing_else(
        self, state: MockState, name: str
    ) -> None:
        await _at(state, 3)

        async with _run(_runtime(state, epoch=3)) as (ctx, floor):
            ring = ctx.deps.provide(KeyringDepKey)
            assert await read_named_floor(ctx, name) is None

            await raise_named_floor(ctx, name, 2, reason="rotated")

            with pytest.raises(CoreException) as caught:
                await raise_named_floor(ctx, name, 2, reason="replayed")

            assert _code(caught) == "core.crypto.floor_regression"
            assert await read_named_floor(ctx, name) == 2
            floor.observe(await read_floor_record(ctx, "security_epoch"), now=utcnow())

            assert (floor.epoch, floor.revision, ring.stats().revocations) == (3, 0, 0)

    @pytest.mark.parametrize(
        ("name", "epoch"),
        [("security_epoch", 9), (keyset_floor_name("partners"), -1)],
        ids=["the-security-epoch", "a-negative-epoch"],
    )
    async def test_a_malformed_named_write_is_refused(
        self, state: MockState, name: str, epoch: int
    ) -> None:
        async with _run(_runtime(state)) as (ctx, _):
            with pytest.raises(CoreException) as caught:
                await raise_named_floor(ctx, name, epoch, reason="x")

        assert _code(caught) == "core.crypto.floor_input_invalid"


# ....................... #


class TestTheRollbackDrill:
    """The security policy recovery drill, one test, in the order an operator meets it."""

    async def test_rollback_grant_expiry_and_a_declared_floor(
        self, state: MockState, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        audit = _Audit()

        # 1. No declared floor: boots uninitialized; init, then raise to 3.
        async with _run(_runtime(state, epoch=3, audit=audit)) as (ctx, floor):
            assert floor.status == "uninitialized"

            with _operator(ctx):
                await init_security_floor(ctx, floor, reason="first")
                await raise_security_floor(ctx, floor, to=3, reason="policy 3 shipped")

        # 2. The old binary, epoch 2: refused.
        with pytest.raises(CoreException) as caught:
            async with _runtime(state, epoch=2).scope():
                pass

        assert _code(caught) == "core.crypto.policy_below_floor"

        # 3. A one-hour grant for epoch 2: it boots, and the audit entry names the actor.
        async with _run(_runtime(state, epoch=3, audit=audit)) as (ctx, floor):
            with _operator(ctx):
                await grant_recovery(
                    ctx,
                    floor,
                    admit_epoch=2,
                    expires=timedelta(hours=1),
                    verified=True,
                    reason="restore",
                )

        assert audit.entries[-1].action == "crypto.security_floor.grant"
        assert audit.entries[-1].actor_id == _OPERATOR

        old = _runtime(state, epoch=2)

        async with old.scope():
            ctx = old.get_context()
            ring = ctx.deps.provide(KeyringDepKey)
            await ring.encrypt(b"x", tenant=None)

            # 4. Past the expiry: the running process refuses its next operation and is
            #    not ready, with refresh off; a new boot of epoch 2 is refused again.
            advance_floor_clock(monkeypatch, timedelta(hours=2))

            with pytest.raises(CoreException) as caught:
                await ring.encrypt(b"x", tenant=None)

            assert _code(caught) == "core.crypto.policy_below_floor"
            status, _ = await evaluate_readiness(ctx, {"floor": SecurityFloorDepKey})
            assert status == 503

        with pytest.raises(CoreException):
            async with _runtime(state, epoch=2).scope():
                pass

        monkeypatch.undo()

        # 5. Declared at 3, with a fresh grant for epoch 2: refused at wiring, since an
        #    unsigned grant never crosses the declared floor.
        async with _run(_runtime(state, epoch=3, audit=audit)) as (ctx, floor):
            with _operator(ctx):
                await grant_recovery(
                    ctx,
                    floor,
                    admit_epoch=2,
                    expires=timedelta(hours=1),
                    verified=True,
                    reason="restore",
                )

        with pytest.raises(CoreException) as caught:
            _runtime(state, epoch=2, declared=3)

        assert _code(caught) == "core.crypto.policy_below_floor"

        # 6. The record deleted under a declared floor of 3: refused.
        state.clear()

        with pytest.raises(CoreException) as caught:
            async with _runtime(state, epoch=3, declared=3).scope():
                pass

        assert _code(caught) == "core.crypto.floor_record_missing"


def test_an_unread_floor_holds_the_declared_witness() -> None:
    floor = SecurityFloorState(declared=2, policy_epoch=3)

    assert (floor.status, floor.epoch, floor.restricting) == ("unread", 2, False)


# ....................... #


@pytest.mark.parametrize("check", SECURITY_FLOOR_BATTERY, ids=lambda check: check.__name__)
async def test_the_mock_store_runs_the_battery(check: Check) -> None:
    await check(context_from_deps(MockDepsModule(state=MockState())(), audit_deps()))
