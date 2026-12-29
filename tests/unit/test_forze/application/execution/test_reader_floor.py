"""RFC 0105 P3: the crypto.reader_floor startup step and its durable migration floor."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import pytest

from forze.application.contracts.crypto import (
    CRYPTO_READER_GENERATION,
    AesGcmAead,
    CryptoPolicy,
    KeyRef,
    StaticKeyDirectory,
    migration_floor_name,
)
from forze.application.contracts.crypto.floor import security_floor_contributions
from forze.application.execution import (
    CryptoDepsModule,
    DeploymentProfile,
    ExecutionRuntime,
    build_runtime,
)
from forze.application.execution.crypto import floor as floor_exec
from forze.application.execution.crypto.floor import (
    READER_FLOOR_STEP,
    raise_named_floor,
    read_floor_record,
    read_named_floor,
)
from forze.base.exceptions import CoreException, exc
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

    async def test_first_v1_issue_records_generation_1(self, state: MockState) -> None:
        async with _run(_runtime(state)) as ctx:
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
        calls = 0
        real = floor_exec.read_named_floor

        async def first_then_after(ctx: Any, name: str) -> Any:
            nonlocal calls
            calls += 1
            return 1 if calls == 1 else after

        async def fail_raise(*args: Any, **kwargs: Any) -> Any:
            raise exc.infrastructure("store down")

        monkeypatch.setattr(floor_exec, "read_named_floor", first_then_after)
        monkeypatch.setattr(floor_exec, "raise_named_floor", fail_raise)

        with pytest.raises(CoreException) as caught:
            async with _run(_runtime(state, v2=True, min_reader_generation=2)) as _:
                pass

        assert _code(caught) == code
        assert real is not None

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
        await _seed(state, 2)
        real = floor_exec.read_named_floor
        calls = 0

        async def stale_then_real(ctx: Any, name: str) -> Any:
            nonlocal calls
            calls += 1

            if calls == 1:
                return 1

            return await real(ctx, name)

        monkeypatch.setattr(floor_exec, "read_named_floor", stale_then_real)

        async with _run(_runtime(state, v2=True, min_reader_generation=2)) as _:
            pass

        record = await _stored(state)
        assert record is not None and record.epoch == 2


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

    @pytest.mark.parametrize(
        "stored", [0, -1, True, "2", 2.5], ids=["zero", "negative", "bool", "text", "float"]
    )
    async def test_a_malformed_stored_floor_refuses_startup(
        self, state: MockState, monkeypatch: pytest.MonkeyPatch, stored: Any
    ) -> None:
        async def malformed(ctx: Any, name: str) -> Any:
            return stored

        monkeypatch.setattr(floor_exec, "read_named_floor", malformed)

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
