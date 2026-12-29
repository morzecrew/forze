"""RFC 0105 P3: the crypto.reader_floor startup step and its durable migration floor."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import hypothesis.strategies as st
import pytest
from hypothesis import given, settings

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
    ExecutionRuntime,
    build_runtime,
)
from forze.application.execution.crypto import floor as floor_exec
from forze.application.execution.crypto.floor import (
    READER_FLOOR_CAPABILITY,
    READER_FLOOR_STEP,
    raise_named_floor,
    read_floor_record,
    read_named_floor,
)
from forze.base.exceptions import CoreException, ExceptionKind, exc
from forze_mock import MockDepsModule, MockKeyManagement
from forze_mock.adapters.document import MockDocumentAdapter
from forze_mock.state import MockState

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


def _runtime(
    state: MockState,
    *,
    epoch: int = 3,
    v2: bool = False,
    min_reader_generation: int = 1,
    floor_record: bool = True,
    specs: bool = True,
    lifecycle_steps: tuple[LifecycleStep, ...] = (),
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
            ),
        ),
        specs=security_floor_contributions() if specs else None,
        deployment=DeploymentProfile.SERVERLESS,
        lifecycle_steps=lifecycle_steps,
    )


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

    @settings(max_examples=120, deadline=None)
    @given(data=st.data())
    def test_generated_floor_waiter_chains_never_cycle(self, data: st.DataObject) -> None:
        size = data.draw(st.integers(min_value=1, max_value=8))
        waiters = data.draw(st.sets(st.integers(min_value=0, max_value=size - 1), min_size=1))
        steps: list[LifecycleStep] = []

        for i in range(size):
            requires: list[str] = []
            after: list[str] = [f"cap:{i}"]

            if i in waiters:
                after.append(READER_FLOOR_CAPABILITY)

            depends_on: list[str] = []
            earlier = (
                data.draw(
                    st.lists(
                        st.integers(min_value=0, max_value=i - 1),
                        unique=True,
                        max_size=min(i, 2),
                    )
                )
                if i > 0
                else []
            )

            for j in earlier:
                kind = data.draw(st.sampled_from(("requires", "after", "depends_on")))

                if kind == "requires":
                    requires.append(f"cap:{j}")

                elif kind == "after":
                    after.append(f"cap:{j}")

                else:
                    depends_on.append(f"step:{j}")

            steps.append(
                LifecycleStep(
                    id=f"step:{i}",
                    provides=(f"cap:{i}",),
                    requires=tuple(requires),
                    after=tuple(after),
                    depends_on=tuple(depends_on),
                )
            )

        try:
            runtime = _runtime(MockState(), lifecycle_steps=tuple(steps))
        except CoreException as error:
            assert error.kind is not ExceptionKind.INTERNAL, error
        else:
            assert {step.id for step in steps} <= set(runtime.lifecycle.graph.steps)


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
