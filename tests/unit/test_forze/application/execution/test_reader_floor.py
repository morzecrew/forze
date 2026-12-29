"""RFC 0105 P3: the crypto.reader_floor startup step and its durable migration floor."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import attrs
import hypothesis.strategies as st
import pytest
from hypothesis import example, given, settings

from forze.application.contracts.crypto import (
    CRYPTO_READER_GENERATION,
    AesGcmAead,
    CryptoPolicy,
    KeyRef,
    KeyringDepKey,
    StaticKeyDirectory,
    migration_floor_name,
)
from forze.application.contracts.crypto.floor import (
    floor_record_id,
    security_floor_contributions,
)
from forze.application.contracts.execution import LifecycleStep
from forze.application.execution import (
    CryptoDepsModule,
    DeploymentProfile,
    Deps,
    ExecutionRuntime,
    build_runtime,
)
from forze.application.execution.crypto import floor as floor_exec
from forze.application.execution.crypto.floor import (
    READER_FLOOR_CAPABILITY,
    READER_FLOOR_STEP,
    SECURITY_FLOOR_REFRESH_STEP,
    SECURITY_FLOOR_STEP,
    raise_named_floor,
    read_floor_record,
    read_named_floor,
)
from forze.base.exceptions import CoreException, ExceptionKind, exc
from forze_kms.local import LockableKeyManagement
from forze_mock import MockDepsModule, MockKeyManagement
from forze_mock.adapters.document import MockDocumentAdapter
from forze_mock.state import MockState
from forze_sqlite import SqliteClient, SqliteDepsModule
from tests.support.sqlite_store import MASTER, sqlite_store

pytestmark = pytest.mark.unit

# ----------------------- #

_V1_AES = frozenset({"fzev1/aes-256-gcm", "fzec1/aes-256-gcm"})
_V2_AES = frozenset({"fzev2/aes-256-gcm", "fzec2/aes-256-gcm"})
_DEPLOYMENT = migration_floor_name("deployment")


def _policy(epoch: int, *, v2: bool) -> CryptoPolicy:
    if not v2:
        return CryptoPolicy(name=f"app/{epoch}", epoch=epoch)

    return CryptoPolicy(
        name=f"app/{epoch}",
        epoch=epoch,
        suites={"issue": _V2_AES, "read": _V1_AES | _V2_AES},
        mode="report",
    )


@attrs.define(slots=True, frozen=True, kw_only=True)
class _GeneratedStep:
    name: str
    origin: int
    after_floor: bool
    requires: tuple[int, ...]
    after: tuple[int, ...]
    depends_on: tuple[int, ...]
    floor_link: str = "after"


class _StepsContributor:
    """A deps module contributing lifecycle steps."""

    def __init__(self, steps: tuple[LifecycleStep, ...]) -> None:
        self.steps = steps

    def __call__(self) -> Deps:
        return Deps()

    def lifecycle_steps(
        self,
        specs: Any,
        plan: Any,
        framework: Any,
    ) -> tuple[LifecycleStep, ...]:
        return self.steps

    def startup_expectations(
        self,
        specs: Any,
        plan: Any,
        framework: Any,
    ) -> tuple[Any, ...]:
        return ()


@st.composite
def _generated_wiring_graph(draw: st.DrawFn) -> tuple[_GeneratedStep, ...]:
    size = draw(st.integers(min_value=2, max_value=9))
    base_indices = draw(
        st.sets(st.integers(min_value=0, max_value=size - 1), min_size=1, max_size=size - 1)
    )
    waiters = draw(st.sets(st.integers(min_value=0, max_value=size - 1), min_size=1))
    steps: list[_GeneratedStep] = []

    for i in range(size):
        origin = 0 if i in base_indices else draw(st.integers(min_value=1, max_value=2))
        earlier = (
            draw(
                st.lists(
                    st.integers(min_value=0, max_value=i - 1),
                    unique=True,
                    max_size=min(i, 2),
                )
            )
            if i > 0
            else []
        )
        requires: list[int] = []
        after: list[int] = []
        depends_on: list[int] = []

        for j in earlier:
            kind = draw(st.sampled_from(("requires", "after", "depends_on")))

            if origin == 0 and j not in base_indices and kind != "after":
                kind = "after"

            if kind == "requires":
                requires.append(j)

            elif kind == "after":
                after.append(j)

            else:
                depends_on.append(j)

        steps.append(
            _GeneratedStep(
                name=f"step:{i}",
                origin=origin,
                after_floor=i in waiters,
                requires=tuple(requires),
                after=tuple(after),
                depends_on=tuple(depends_on),
                floor_link=(
                    draw(st.sampled_from(("requires", "depends_on", "after")))
                    if i in waiters and origin != 0
                    else "after"
                ),
            )
        )

    return tuple(steps)


def _materialize_wiring(
    graph: tuple[_GeneratedStep, ...],
) -> tuple[tuple[LifecycleStep, ...], tuple[_StepsContributor, ...]]:
    steps = tuple(
        LifecycleStep(
            id=spec.name,
            provides=(f"{spec.name}.cap",),
            requires=tuple(f"{graph[j].name}.cap" for j in spec.requires)
            + (
                (READER_FLOOR_CAPABILITY,)
                if spec.after_floor and spec.floor_link == "requires"
                else ()
            ),
            after=(
                tuple(f"{graph[j].name}.cap" for j in spec.after)
                + (f"{spec.name}.cap",)
                + (
                    (READER_FLOOR_CAPABILITY,)
                    if spec.after_floor and spec.floor_link == "after"
                    else ()
                )
            ),
            depends_on=tuple(graph[j].name for j in spec.depends_on)
            + (
                (READER_FLOOR_STEP,) if spec.after_floor and spec.floor_link == "depends_on" else ()
            ),
        )
        for spec in graph
    )
    base = tuple(step for spec, step in zip(graph, steps, strict=True) if spec.origin == 0)
    contributors = tuple(
        _StepsContributor(
            tuple(step for spec, step in zip(graph, steps, strict=True) if spec.origin == origin)
        )
        for origin in (1, 2)
        if any(spec.origin == origin for spec in graph)
    )

    return base, contributors


def _g(
    name: str,
    origin: int,
    *,
    after_floor: bool = False,
    floor_link: str = "after",
    requires: tuple[int, ...] = (),
    after: tuple[int, ...] = (),
    depends_on: tuple[int, ...] = (),
) -> _GeneratedStep:
    return _GeneratedStep(
        name=name,
        origin=origin,
        after_floor=after_floor,
        requires=requires,
        after=after,
        depends_on=depends_on,
        floor_link=floor_link,
    )


_W_S_X_GRAPH = (
    _g("W", 0, after_floor=True),
    _g("S", 1, requires=(0,)),
    _g("X", 0, after=(1,)),
)

_W_S_X_AFTER_GRAPH = (
    _g("W", 0, after_floor=True),
    _g("S", 1, after=(0,)),
    _g("X", 0, after=(1,)),
)

_W_S_X_DEPENDS_ON_GRAPH = (
    _g("W", 0, after_floor=True),
    _g("S", 1, depends_on=(0,)),
    _g("X", 0, after=(1,)),
)

_CONTRIB_WAITER_BASE_CONSUMER_GRAPH = (
    _g("W", 1, after_floor=True, floor_link="requires"),
    _g("X", 0, after=(0,)),
)

_CONTRIB_WAITER_CONTRIB_BRIDGE_BASE_CONSUMER_GRAPH = (
    _g("W", 1, after_floor=True, floor_link="after"),
    _g("S", 2, requires=(0,)),
    _g("X", 0, after=(1,)),
)

_BASE_WAITER_BASE_MID_CONTRIB_BRIDGE_BASE_CONSUMER_GRAPH = (
    _g("W", 0, after_floor=True),
    _g("M", 0, depends_on=(0,)),
    _g("S", 1, requires=(1,)),
    _g("X", 0, after=(2,)),
)

_CONTRIB_CHAIN_LEN4_GRAPH = (
    _g("W", 1, after_floor=True, floor_link="depends_on"),
    _g("M1", 1, requires=(0,)),
    _g("M2", 2, after=(1,)),
    _g("X", 0, after=(2,)),
)

_CONTRIB_CHAIN_DEEP_GRAPH = (
    _g("W", 1, after_floor=True, floor_link="after"),
    _g("M1", 1, depends_on=(0,)),
    _g("M2", 1, requires=(1,)),
    _g("M3", 2, after=(2,)),
    _g("M4", 2, requires=(3,)),
    _g("X", 0, after=(4,)),
)


def _runtime(
    state: MockState,
    *,
    epoch: int = 3,
    v2: bool = False,
    min_reader_generation: int = 1,
    floor_record: bool = True,
    floor_refresh: timedelta | None = None,
    deployment: DeploymentProfile = DeploymentProfile.SERVERLESS,
    specs: bool = True,
    lifecycle_steps: tuple[LifecycleStep, ...] = (),
    contributors: tuple[_StepsContributor, ...] = (),
) -> ExecutionRuntime:
    return build_runtime(
        (
            MockDepsModule(state=state),
            CryptoDepsModule(
                kms=MockKeyManagement(),
                directory=StaticKeyDirectory(KeyRef(key_id="cmk")),
                aead=AesGcmAead(),
                required_crypto=_policy(epoch, v2=v2),
                min_reader_generation=min_reader_generation,
                floor_record=floor_record,
                floor_refresh=floor_refresh,
            ),
            *contributors,
        ),
        specs=security_floor_contributions() if specs else None,
        deployment=deployment,
        lifecycle_steps=lifecycle_steps,
    )


def _sealed_runtime(
    directory: Path,
    *,
    v2: bool = False,
    min_reader_generation: int = 1,
    hide_aead: bool = False,
) -> tuple[ExecutionRuntime, SqliteClient]:
    client = SqliteClient(directory=directory)
    kms = LockableKeyManagement()
    kms.unlock(dict(MASTER))
    crypto = CryptoDepsModule(
        kms=kms,
        directory=StaticKeyDirectory(KeyRef(key_id="k1")),
        aead=AesGcmAead(),
        required_crypto=_policy(3, v2=v2),
        min_reader_generation=min_reader_generation,
        floor_record=True,
    )
    runtime = build_runtime(
        (
            SqliteDepsModule(
                client=client,
                documents=["security_floor"],
                store="floor",
                tx=(),
            ),
            _NoAeadCryptoModule(crypto) if hide_aead else crypto,
        ),
        specs=security_floor_contributions(),
        deployment=DeploymentProfile.SERVERLESS,
    )

    return runtime, client


class _NoAeadKeyring:
    """A KeyringPort that delegates every method but hides the concrete keyring's ``aead``."""

    def __init__(self, inner: Any) -> None:
        self._inner = inner

    def __getattr__(self, name: str) -> Any:
        if name == "aead":
            raise AttributeError(name)

        return getattr(self._inner, name)


class _NoAeadCryptoModule:
    """CryptoDepsModule with its KeyringDepKey replaced by a protocol port lacking ``aead``."""

    def __init__(self, inner: CryptoDepsModule) -> None:
        self._inner = inner

    def __call__(self) -> Deps:
        deps = self._inner()
        plain = dict(deps.plain_deps)
        plain[KeyringDepKey] = _NoAeadKeyring(plain[KeyringDepKey])
        return Deps.plain(plain)


@asynccontextmanager
async def _run(runtime: ExecutionRuntime) -> AsyncIterator[Any]:
    async with runtime.scope():
        yield runtime.get_context()


async def _seed(state: MockState, epoch: int) -> None:
    """Write the deployment migration floor at *epoch* from a booted v1 runtime."""

    async with _run(_runtime(state, min_reader_generation=1)) as ctx:
        await raise_named_floor(ctx, _DEPLOYMENT, epoch, reason="seed")


async def _stored(state: MockState) -> Any:
    async with _run(_runtime(state, floor_record=False)) as ctx:
        return await read_floor_record(ctx, _DEPLOYMENT)


def _set_raw_epoch(state: MockState, raw: Any) -> None:
    """Write *raw* as the stored JSON epoch of the deployment floor record, as a tampered or
    foreign writer in the real store could leave it."""

    row = state.documents["security_floor"][floor_record_id(_DEPLOYMENT)]
    row["epoch"] = raw


async def _plant_raw_epoch(state: MockState, raw: Any) -> None:
    """Create the floor record through a real boot, then overwrite its stored epoch with *raw*."""

    async with _run(_runtime(state)) as _:
        pass

    _set_raw_epoch(state, raw)


def _code(info: pytest.ExceptionInfo[CoreException]) -> str | None:
    return info.value.code


def _assert_ordered(runtime: ExecutionRuntime, *step_ids: str) -> None:
    order = [step_id for wave in runtime.lifecycle.graph.waves for step_id in wave]
    positions = [order.index(step_id) for step_id in step_ids]

    assert positions == sorted(positions) and len(set(positions)) == len(positions)


@pytest.fixture
def state() -> MockState:
    return MockState()


# ----------------------- #


class TestWriteGate:
    async def test_first_v2_issue_records_generation_2_and_runs_the_step(
        self, state: MockState
    ) -> None:
        runtime = _runtime(state, v2=True, min_reader_generation=2)

        assert READER_FLOOR_STEP in runtime.lifecycle.graph.steps

        async with _run(runtime) as ctx:
            assert await read_named_floor(ctx, _DEPLOYMENT) == 2

        record = await _stored(state)
        assert record is not None
        assert (record.name, record.epoch) == (_DEPLOYMENT, 2)

    async def test_a_higher_chunked_issue_generation_raises_the_floor(
        self, state: MockState
    ) -> None:
        policy = CryptoPolicy(
            name="app/mixed",
            epoch=3,
            suites={
                "issue": frozenset({"fzev1/aes-256-gcm", "fzec2/aes-256-gcm"}),
                "read": _V1_AES | _V2_AES,
            },
            mode="report",
        )
        runtime = build_runtime(
            (
                MockDepsModule(state=state),
                CryptoDepsModule(
                    kms=MockKeyManagement(),
                    directory=StaticKeyDirectory(KeyRef(key_id="cmk")),
                    aead=AesGcmAead(),
                    required_crypto=policy,
                    min_reader_generation=2,
                    floor_record=True,
                ),
            ),
            specs=security_floor_contributions(),
            deployment=DeploymentProfile.SERVERLESS,
        )

        async with _run(runtime) as ctx:
            assert await read_named_floor(ctx, _DEPLOYMENT) == 2

        with pytest.raises(CoreException) as caught:
            async with _run(_runtime(state, min_reader_generation=1)) as _:
                pass

        assert _code(caught) == "core.crypto.reader_generation_below_floor"

    async def test_first_v1_issue_records_generation_1(self, state: MockState) -> None:
        runtime = _runtime(state)

        assert READER_FLOOR_STEP in runtime.lifecycle.graph.steps

        async with _run(runtime) as ctx:
            assert await read_named_floor(ctx, _DEPLOYMENT) == 1

    async def test_raising_is_a_rev_checked_update_and_an_equal_or_lower_floor_is_a_noop(
        self, state: MockState
    ) -> None:
        async with _run(_runtime(state)) as _:
            pass

        first = await _stored(state)
        assert first is not None and first.epoch == 1

        async with _run(_runtime(state, v2=True, min_reader_generation=2)) as _:
            pass

        second = await _stored(state)
        assert second is not None and (second.epoch, second.rev) == (2, 2)

        async with _run(_runtime(state, v2=True, min_reader_generation=2)) as _:
            pass

        assert (await _stored(state)) == second  # type: ignore[comparison-overlap]

    async def test_a_lower_issue_generation_than_the_stored_floor_is_a_noop(
        self, state: MockState
    ) -> None:
        await _seed(state, 2)
        before = await _stored(state)
        assert before is not None

        # A v1 issue suite at generation 1 with a minimum of 2 (build generation 2) boots.
        async with _run(_runtime(state, v2=False, min_reader_generation=2)) as _:
            pass

        after = await _stored(state)
        assert after is not None and (after.epoch, after.rev) == (2, before.rev)

    @pytest.mark.parametrize(
        ("after", "code"),
        [
            (0, "core.crypto.reader_floor_invalid"),
            (3, "core.crypto.reader_generation_below_floor"),
            (1, "core.crypto.reader_floor_write_failed"),
        ],
        ids=["malformed", "above-build", "still-below-issue"],
    )
    async def test_a_failed_raise_rechecks_the_store_and_refuses_what_it_finds(
        self,
        state: MockState,
        monkeypatch: pytest.MonkeyPatch,
        after: Any,
        code: str,
    ) -> None:
        await _plant_raw_epoch(state, 1)

        async def fail_raise(*args: Any, **kwargs: Any) -> Any:
            _set_raw_epoch(state, after)
            raise exc.infrastructure("store down")

        monkeypatch.setattr(floor_exec, "raise_named_floor", fail_raise)

        with pytest.raises(CoreException) as caught:
            async with _run(_runtime(state, v2=True, min_reader_generation=2)) as _:
                pass

        assert _code(caught) == code

    async def test_a_non_positive_build_generation_is_refused(
        self, state: MockState, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(floor_exec, "CRYPTO_READER_GENERATION", 0)

        with pytest.raises(CoreException) as caught:
            async with _run(_runtime(state)) as _:
                pass

        assert _code(caught) == "core.crypto.reader_floor_invalid"

    async def test_a_concurrent_raise_that_won_first_is_a_noop(
        self, state: MockState, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        await _plant_raw_epoch(state, 1)
        real = floor_exec.raise_named_floor

        async def won_then_conflicted(ctx: Any, name: str, epoch: int, *, reason: str) -> Any:
            await real(ctx, name, epoch, reason=reason)
            raise exc.precondition("Revision mismatch", code="revision_mismatch")

        monkeypatch.setattr(floor_exec, "raise_named_floor", won_then_conflicted)

        async with _run(_runtime(state, v2=True, min_reader_generation=2)) as _:
            pass

        record = await _stored(state)
        assert record is not None and (record.epoch, record.rev) == (2, 2)


class TestStartupOrder:
    async def test_an_issue_before_the_reader_floor_gate_is_refused(self, state: MockState) -> None:
        issued: list[bytes] = []

        async def issue_early(ctx: Any) -> None:
            ring = ctx.deps.provide(KeyringDepKey)
            issued.append(await ring.encrypt(b"x", tenant=None))

        step = LifecycleStep(id="seed", startup=issue_early, provides=("seed.capability",))
        runtime = _runtime(
            state,
            v2=True,
            min_reader_generation=2,
            lifecycle_steps=(step,),
        )

        with pytest.raises(CoreException) as caught:
            async with _run(runtime) as _:
                pass

        assert _code(caught) == "core.crypto.reader_floor_pending"
        assert issued == []
        assert await _stored(state) is None

    async def test_an_issue_capable_hook_waits_for_the_reader_floor_gate(
        self, state: MockState
    ) -> None:
        issued: list[bytes] = []

        async def issue_after_floor(ctx: Any) -> None:
            ring = ctx.deps.provide(KeyringDepKey)
            issued.append(await ring.encrypt(b"x", tenant=None))

        step = LifecycleStep(
            id="seed",
            startup=issue_after_floor,
            provides=("seed.capability",),
            after=(READER_FLOOR_STEP,),
        )
        runtime = _runtime(
            state,
            v2=True,
            min_reader_generation=2,
            lifecycle_steps=(step,),
        )

        async with _run(runtime) as ctx:
            assert len(issued) == 1
            assert await read_named_floor(ctx, _DEPLOYMENT) == 2

    async def test_a_chain_downstream_of_a_floor_waiter_builds_without_a_cycle(
        self, state: MockState
    ) -> None:
        ran: list[str] = []

        async def seed(ctx: Any) -> None:
            ring = ctx.deps.provide(KeyringDepKey)
            await ring.encrypt(b"x", tenant=None)
            ran.append("seed")

        async def later(_ctx: Any) -> None:
            ran.append("later")

        steps = (
            LifecycleStep(
                id="seed",
                startup=seed,
                provides=("seed.capability",),
                after=(READER_FLOOR_STEP,),
            ),
            LifecycleStep(
                id="later",
                startup=later,
                requires=("seed.capability",),
                provides=("later.capability",),
            ),
        )
        runtime = _runtime(
            state,
            v2=True,
            min_reader_generation=2,
            lifecycle_steps=steps,
        )

        async with _run(runtime) as ctx:
            assert ran == ["seed", "later"]
            assert await read_named_floor(ctx, _DEPLOYMENT) == 2

    @given(graph=_generated_wiring_graph())
    @settings(max_examples=1000, deadline=None)
    @example(graph=_W_S_X_GRAPH)
    @example(graph=_W_S_X_AFTER_GRAPH)
    @example(graph=_W_S_X_DEPENDS_ON_GRAPH)
    @example(graph=_CONTRIB_WAITER_BASE_CONSUMER_GRAPH)
    @example(graph=_CONTRIB_WAITER_CONTRIB_BRIDGE_BASE_CONSUMER_GRAPH)
    @example(graph=_BASE_WAITER_BASE_MID_CONTRIB_BRIDGE_BASE_CONSUMER_GRAPH)
    @example(graph=_CONTRIB_CHAIN_LEN4_GRAPH)
    @example(graph=_CONTRIB_CHAIN_DEEP_GRAPH)
    def test_generated_floor_waiter_chains_never_cycle(
        self, graph: tuple[_GeneratedStep, ...]
    ) -> None:
        base, contributors = _materialize_wiring(graph)
        runtime = _runtime(
            MockState(),
            lifecycle_steps=base,
            contributors=contributors,
        )

        assert {spec.name for spec in graph} <= set(runtime.lifecycle.graph.steps)


class TestMergedFloorOrdering:
    @pytest.mark.parametrize(
        "link",
        [
            {"requires": (READER_FLOOR_CAPABILITY,)},
            {"depends_on": (READER_FLOOR_STEP,)},
            {"after": (READER_FLOOR_CAPABILITY,)},
        ],
        ids=["requires", "depends-on", "after"],
    )
    def test_a_contributor_waiter_in_every_link_kind_is_ordered_after_the_reader_floor(
        self, link: dict[str, tuple[str, ...]]
    ) -> None:
        waiter = LifecycleStep(
            id="contributor.waiter",
            provides=("waiter.cap",),
            **link,
        )
        bridge = LifecycleStep(
            id="contributor.bridge",
            provides=("bridge.cap",),
            requires=("waiter.cap",),
        )
        base = LifecycleStep(
            id="base.consumer",
            provides=("base.consumer.cap",),
            after=("bridge.cap",),
        )
        runtime = _runtime(
            MockState(),
            lifecycle_steps=(base,),
            contributors=(_StepsContributor((waiter, bridge)),),
        )

        _assert_ordered(
            runtime,
            SECURITY_FLOOR_STEP,
            READER_FLOOR_STEP,
            "contributor.waiter",
            "contributor.bridge",
            "base.consumer",
        )

    def test_a_contributor_step_depending_on_the_security_floor_is_ordered_after_it(
        self,
    ) -> None:
        contributor = _StepsContributor(
            (
                LifecycleStep(
                    id="contributor.after_floor",
                    provides=("contributor.cap",),
                    depends_on=(SECURITY_FLOOR_STEP,),
                ),
            )
        )
        base = LifecycleStep(id="base.consumer", after=("contributor.cap",))
        runtime = _runtime(
            MockState(),
            lifecycle_steps=(base,),
            contributors=(contributor,),
        )

        _assert_ordered(
            runtime,
            SECURITY_FLOOR_STEP,
            "contributor.after_floor",
            "base.consumer",
        )
        assert READER_FLOOR_STEP in runtime.lifecycle.graph.steps

    def test_the_refresh_step_runs_after_the_security_floor(self) -> None:
        runtime = _runtime(
            MockState(),
            floor_refresh=timedelta(milliseconds=10),
            deployment=DeploymentProfile.SINGLE_PROCESS,
        )

        _assert_ordered(runtime, SECURITY_FLOOR_STEP, READER_FLOOR_STEP)
        _assert_ordered(runtime, SECURITY_FLOOR_STEP, SECURITY_FLOOR_REFRESH_STEP)

    def test_floor_record_false_leaves_contributor_steps_without_a_floor(self) -> None:
        step = LifecycleStep(id="user.step", provides=("user.cap",))
        runtime = _runtime(
            MockState(),
            floor_record=False,
            contributors=(_StepsContributor((step,)),),
        )

        assert SECURITY_FLOOR_STEP not in runtime.lifecycle.graph.steps
        assert "user.step" in runtime.lifecycle.graph.steps

    def test_specs_false_leaves_contributor_steps_without_a_floor(self) -> None:
        step = LifecycleStep(id="user.step", provides=("user.cap",))
        runtime = _runtime(
            MockState(),
            specs=False,
            contributors=(_StepsContributor((step,)),),
        )

        assert SECURITY_FLOOR_STEP not in runtime.lifecycle.graph.steps
        assert "user.step" in runtime.lifecycle.graph.steps

    def test_a_duplicate_security_floor_step_is_still_refused(self) -> None:
        contributor = _StepsContributor((LifecycleStep(id=SECURITY_FLOOR_STEP),))

        with pytest.raises(CoreException, match="not unique"):
            _runtime(MockState(), contributors=(contributor,))

    def test_a_duplicate_capability_provider_is_still_refused(self) -> None:
        contributor = _StepsContributor(
            (
                LifecycleStep(
                    id="duplicate.provider",
                    provides=(READER_FLOOR_CAPABILITY,),
                ),
            )
        )

        with pytest.raises(CoreException, match="more than one step"):
            _runtime(MockState(), contributors=(contributor,))

    def test_an_unrelated_user_cycle_is_still_refused(self) -> None:
        contributor = _StepsContributor(
            (
                LifecycleStep(
                    id="cycle.a",
                    provides=("a.cap",),
                    depends_on=("cycle.b",),
                ),
                LifecycleStep(
                    id="cycle.b",
                    provides=("b.cap",),
                    depends_on=("cycle.a",),
                ),
            )
        )

        with pytest.raises(CoreException, match="cycle"):
            _runtime(MockState(), contributors=(contributor,))

    def test_a_self_capability_after_is_ignored(self) -> None:
        step = LifecycleStep(
            id="self.after",
            provides=("self.cap",),
            requires=("self.cap",),
            after=("self.cap",),
        )
        runtime = _runtime(MockState(), lifecycle_steps=(step,))

        _assert_ordered(runtime, "self.after", SECURITY_FLOOR_STEP, READER_FLOOR_STEP)

    def test_a_self_depends_on_is_still_refused(self) -> None:
        contributor = _StepsContributor(
            (LifecycleStep(id="self.depends", depends_on=("self.depends",)),)
        )

        with pytest.raises(CoreException, match="self-loop"):
            _runtime(MockState(), contributors=(contributor,))

    @pytest.mark.parametrize(
        ("link", "match"),
        [
            ({"requires": ("missing.cap",)}, "no step provides"),
            ({"depends_on": ("missing.step",)}, "not found"),
        ],
        ids=["requires", "depends-on"],
    )
    def test_a_missing_reference_is_still_refused(
        self,
        link: dict[str, tuple[str, ...]],
        match: str,
    ) -> None:
        contributor = _StepsContributor((LifecycleStep(id="missing.ref", **link),))

        with pytest.raises(CoreException, match=match) as caught:
            _runtime(MockState(), contributors=(contributor,))

        assert caught.value.kind is ExceptionKind.INTERNAL

    def test_an_unknown_after_capability_is_ignored(self) -> None:
        step = LifecycleStep(
            id="after.unknown",
            provides=("after.cap",),
            after=("missing.cap",),
        )
        runtime = _runtime(
            MockState(),
            contributors=(_StepsContributor((step,)),),
        )

        _assert_ordered(runtime, "after.unknown", SECURITY_FLOOR_STEP, READER_FLOOR_STEP)


class TestKeyringSealedFloorStore:
    async def test_only_the_bootstrapping_task_bypasses_the_pending_gate(self) -> None:
        floor = floor_exec.ContributedSecurityFloor(
            policy_epoch=3,
            min_reader_generation=2,
            issue_reader_generation=2,
        )
        floor._require_reader_floor()  # pyright: ignore[reportPrivateUsage]
        suite = "fzev1/aes-256-gcm"

        with pytest.raises(CoreException) as caught:
            floor.admit("issue", suite)

        assert _code(caught) == "core.crypto.reader_floor_pending"

        async with floor_exec._bootstrapping(  # pyright: ignore[reportPrivateUsage]
            floor, frozenset({suite})
        ):
            floor.admit("issue", suite)

            async def issue_elsewhere() -> None:
                floor.admit("issue", suite)

            with pytest.raises(CoreException) as child:
                await asyncio.create_task(issue_elsewhere())

            assert _code(child) == "core.crypto.reader_floor_pending"

            with pytest.raises(CoreException) as worker:
                await asyncio.to_thread(floor.admit, "issue", suite)

            assert _code(worker) == "core.crypto.reader_floor_pending"

    async def test_a_foreign_suite_never_bypasses_the_pending_gate_during_bootstrap(
        self,
    ) -> None:
        floor = floor_exec.ContributedSecurityFloor(
            policy_epoch=3,
            min_reader_generation=2,
            issue_reader_generation=2,
        )
        floor._require_reader_floor()  # pyright: ignore[reportPrivateUsage]
        suite = "fzev1/aes-256-gcm"

        async with floor_exec._bootstrapping(  # pyright: ignore[reportPrivateUsage]
            floor, frozenset({suite})
        ):
            floor.admit("issue", suite)

            with pytest.raises(CoreException) as caught:
                floor.admit("issue", "foreign/other-suite")

        assert _code(caught) == "core.crypto.reader_floor_pending"

    async def test_another_floor_does_not_share_the_bootstrap_token(self) -> None:
        floor = floor_exec.ContributedSecurityFloor(
            policy_epoch=3,
            min_reader_generation=2,
            issue_reader_generation=2,
        )
        other = floor_exec.ContributedSecurityFloor(
            policy_epoch=3,
            min_reader_generation=2,
            issue_reader_generation=2,
        )
        floor._require_reader_floor()  # pyright: ignore[reportPrivateUsage]
        other._require_reader_floor()  # pyright: ignore[reportPrivateUsage]
        suite = "fzev1/aes-256-gcm"

        async with floor_exec._bootstrapping(  # pyright: ignore[reportPrivateUsage]
            floor, frozenset({suite})
        ):
            assert (
                floor_exec._bootstrap_issue_suites(other)  # pyright: ignore[reportPrivateUsage]
                == frozenset()
            )

            with pytest.raises(CoreException) as caught:
                other.admit("issue", suite)

        assert _code(caught) == "core.crypto.reader_floor_pending"

    async def test_bootstrap_issue_without_expiring_is_admitted(self) -> None:
        floor = floor_exec.ContributedSecurityFloor(
            policy_epoch=3,
            min_reader_generation=2,
            issue_reader_generation=2,
        )
        floor._require_reader_floor()  # pyright: ignore[reportPrivateUsage]
        suite = "fzev1/aes-256-gcm"

        async with floor_exec._bootstrapping(  # pyright: ignore[reportPrivateUsage]
            floor, frozenset({suite})
        ):
            floor.admit("issue", suite, expire=False)

    async def test_bootstrap_still_refuses_a_policy_below_the_floor(self) -> None:
        floor = floor_exec.ContributedSecurityFloor(
            policy_epoch=3,
            min_reader_generation=2,
            issue_reader_generation=2,
        )
        floor._require_reader_floor()  # pyright: ignore[reportPrivateUsage]
        floor.below = True
        suite = "fzev1/aes-256-gcm"

        async with floor_exec._bootstrapping(  # pyright: ignore[reportPrivateUsage]
            floor, frozenset({suite})
        ):
            with pytest.raises(CoreException) as caught:
                floor.admit("issue", suite)

        assert _code(caught) == "core.crypto.policy_below_floor"

    async def test_bootstrap_still_refuses_a_withdrawn_suite(self) -> None:
        floor = floor_exec.ContributedSecurityFloor(
            policy_epoch=3,
            min_reader_generation=2,
            issue_reader_generation=2,
        )
        floor._require_reader_floor()  # pyright: ignore[reportPrivateUsage]
        suite = "fzev1/aes-256-gcm"
        floor._denied = frozenset({("issue", suite)})  # pyright: ignore[reportPrivateUsage]

        async with floor_exec._bootstrapping(  # pyright: ignore[reportPrivateUsage]
            floor, frozenset({suite})
        ):
            with pytest.raises(CoreException) as caught:
                floor.admit("issue", suite)

        assert _code(caught) == "core.crypto.policy_denied"

    async def test_a_new_sealed_floor_store_bootstraps_and_records_the_floor(
        self, tmp_path: Path
    ) -> None:
        runtime, client = _sealed_runtime(tmp_path)

        try:
            async with _run(runtime) as ctx:
                assert await read_named_floor(ctx, _DEPLOYMENT) == 1

        finally:
            await client.close()

    async def test_a_custom_keyring_port_without_an_aead_does_not_crash_boot(
        self, tmp_path: Path
    ) -> None:
        runtime, client = _sealed_runtime(tmp_path, hide_aead=True)

        try:
            with pytest.raises(CoreException) as caught:
                async with _run(runtime) as _:
                    pass

        finally:
            await client.close()

        assert _code(caught) == "core.crypto.reader_floor_pending"

    def test_a_missing_keyring_provider_leaves_bootstrap_without_an_allowance(self) -> None:
        class _SealedPort:
            async def keyring_dependencies(self, record_id: Any) -> frozenset[tuple[str, str]]:
                return frozenset()

        port = _SealedPort()
        ctx = SimpleNamespace(
            doc=SimpleNamespace(query=lambda _: port),
            deps=SimpleNamespace(exists=lambda _: False),
        )

        assert floor_exec._floor_store_issue_suites(ctx) == frozenset()  # pyright: ignore[reportPrivateUsage]

    def test_a_custom_keyring_port_falls_back_to_the_wired_aead_defaults(self) -> None:
        class _SealedPort:
            async def keyring_dependencies(self, record_id: Any) -> frozenset[tuple[str, str]]:
                return frozenset()

        port = _SealedPort()
        keyring = SimpleNamespace(
            aead=AesGcmAead(),
            policy=object(),
            min_reader_generation="two",
        )
        ctx = SimpleNamespace(
            doc=SimpleNamespace(query=lambda _: port),
            deps=SimpleNamespace(
                exists=lambda _: True,
                provide=lambda _: keyring,
            ),
        )

        assert floor_exec._floor_store_issue_suites(ctx) == frozenset(  # pyright: ignore[reportPrivateUsage]
            {"fzev1/aes-256-gcm"}
        )

    async def test_a_sealed_floor_store_raises_a_stored_floor_before_enforcing_it(
        self, tmp_path: Path
    ) -> None:
        store = sqlite_store(tmp_path, documents=["security_floor"], store="floor", tx=())

        try:
            await raise_named_floor(store.ctx, _DEPLOYMENT, 1, reason="seed")

        finally:
            await store.close()

        runtime, client = _sealed_runtime(tmp_path, v2=True, min_reader_generation=2)

        try:
            async with _run(runtime) as ctx:
                assert await read_named_floor(ctx, _DEPLOYMENT) == 2

        finally:
            await client.close()


class TestBootRefusal:
    async def test_a_configuration_below_the_stored_floor_refuses_startup(
        self, state: MockState
    ) -> None:
        await _seed(state, 2)

        with pytest.raises(CoreException) as caught:
            async with _run(_runtime(state, min_reader_generation=1)) as _:
                pass

        assert _code(caught) == "core.crypto.reader_generation_below_floor"

    async def test_a_build_below_the_stored_floor_refuses_startup(
        self, state: MockState, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        await _seed(state, 2)
        monkeypatch.setattr(floor_exec, "CRYPTO_READER_GENERATION", 1)

        with pytest.raises(CoreException) as caught:
            async with _run(_runtime(state, v2=True, min_reader_generation=2)) as _:
                pass

        assert _code(caught) == "core.crypto.reader_generation_below_floor"
        assert CRYPTO_READER_GENERATION == 2

    async def test_a_persisted_true_floor_refuses_startup_rather_than_coercing_to_1(
        self, state: MockState
    ) -> None:
        await _plant_raw_epoch(state, True)

        with pytest.raises(CoreException) as caught:
            async with _run(_runtime(state, v2=True, min_reader_generation=2)) as _:
                pass

        assert _code(caught) == "core.crypto.reader_floor_invalid"

    async def test_a_persisted_2_point_0_floor_refuses_startup_rather_than_coercing_to_2(
        self, state: MockState
    ) -> None:
        await _plant_raw_epoch(state, 2.0)

        with pytest.raises(CoreException) as caught:
            async with _run(_runtime(state, v2=True, min_reader_generation=2)) as _:
                pass

        assert _code(caught) == "core.crypto.reader_floor_invalid"

    @pytest.mark.parametrize(
        "stored",
        [False, True, 2.0, "2", None, {}, [], 0, -1, 2.5],
        ids=[
            "bool-false",
            "bool-true",
            "integral-float",
            "numeric-string",
            "null",
            "object",
            "array",
            "zero",
            "negative",
            "fractional-float",
        ],
    )
    async def test_every_non_int_persisted_epoch_refuses_startup(
        self, state: MockState, stored: Any
    ) -> None:
        await _plant_raw_epoch(state, stored)

        with pytest.raises(CoreException) as caught:
            async with _run(_runtime(state)) as _:
                pass

        assert _code(caught) == "core.crypto.reader_floor_invalid"


class TestFailedWrite:
    async def test_a_failing_write_port_refuses_startup(
        self, state: MockState, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        async def refuse_create(self: Any, *args: Any, **kwargs: Any) -> Any:
            raise exc.infrastructure("floor store down")

        monkeypatch.setattr(MockDocumentAdapter, "create", refuse_create)

        with pytest.raises(CoreException) as caught:
            async with _run(_runtime(state, v2=True, min_reader_generation=2)) as _:
                pass

        assert _code(caught) == "core.crypto.reader_floor_write_failed"

    async def test_a_failing_write_on_the_v1_path_refuses_startup(
        self, state: MockState, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        async def refuse_create(self: Any, *args: Any, **kwargs: Any) -> Any:
            raise exc.infrastructure("floor store down")

        monkeypatch.setattr(MockDocumentAdapter, "create", refuse_create)

        with pytest.raises(CoreException) as caught:
            async with _run(_runtime(state)) as _:
                pass

        assert _code(caught) == "core.crypto.reader_floor_write_failed"

    async def test_a_failed_write_with_a_failed_recovery_read_still_refuses_with_write_failed(
        self, state: MockState, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        real_project = MockDocumentAdapter.project
        calls = 0

        async def project_after_fail(self: Any, *args: Any, **kwargs: Any) -> Any:
            nonlocal calls
            calls += 1

            if calls > 1:
                raise exc.infrastructure("floor store down")

            return await real_project(self, *args, **kwargs)

        async def refuse_create(self: Any, *args: Any, **kwargs: Any) -> Any:
            raise exc.infrastructure("floor store down")

        monkeypatch.setattr(MockDocumentAdapter, "project", project_after_fail)
        monkeypatch.setattr(MockDocumentAdapter, "create", refuse_create)

        with pytest.raises(CoreException) as caught:
            async with _run(_runtime(state, v2=True, min_reader_generation=2)) as _:
                pass

        assert _code(caught) == "core.crypto.reader_floor_write_failed"
