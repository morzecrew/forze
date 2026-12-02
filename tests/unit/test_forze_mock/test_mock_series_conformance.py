"""Mock series — the shared conformance battery, sealed and unsealed."""

from __future__ import annotations

from uuid import uuid4

import pytest

from forze.application.contracts.crypto import KeyRef, StaticKeyDirectory
from forze.application.contracts.series import SeriesSpec
from forze.application.execution import CryptoDepsModule
from forze.application.execution.series import series_engine
from forze.testing import context_from_modules
from forze_kms.local import LockableKeyManagement
from forze_mock import MockDepsModule
from forze_mock.adapters.series import MockSeriesRows
from forze_mock.state import MockState
from forze.base.primitives import FrozenTimeSource, bind_time_source
from tests.support.series_conformance import CLOCK, MASTER, SERIES_BATTERY, Check, SeriesHarness

# ----------------------- #


@pytest.fixture(params=[True, False], ids=["sealed", "unsealed"])
def harness(request: pytest.FixtureRequest) -> SeriesHarness:
    run = uuid4().hex[:8]
    state = MockState()
    kms: LockableKeyManagement | None = None
    modules: list[object] = [MockDepsModule(state=state)]

    if request.param:
        kms = LockableKeyManagement()
        kms.unlock(dict(MASTER))
        modules.append(CryptoDepsModule(kms=kms, directory=StaticKeyDirectory(KeyRef(key_id="k1"))))

    ctx = context_from_modules(*modules)  # type: ignore[arg-type]

    def rows(spec: SeriesSpec) -> MockSeriesRows:
        return MockSeriesRows(state_store=state, name=str(spec.name))

    return SeriesHarness(
        engine=lambda spec: series_engine(ctx, spec, rows(spec)),
        rows=rows,
        name=lambda label: f"{label}-{run}",
        kms=kms,
    )


@pytest.mark.conformance(plane="series", engine="mock")
@pytest.mark.parametrize("check", SERIES_BATTERY, ids=lambda check: check.__name__)
async def test_series_battery(check: Check, harness: SeriesHarness) -> None:
    with bind_time_source(FrozenTimeSource(CLOCK)):
        await check(harness)


async def test_an_append_whose_compaction_fails_still_stores_its_round() -> None:
    from datetime import UTC, datetime, timedelta

    from forze.base.exceptions import CoreException, exc

    class FailingDrops:
        """The mock's rows, except that every drop fails."""

        def __init__(self, inner: MockSeriesRows) -> None:
            self.inner = inner

        def __getattr__(self, name: str) -> object:
            return getattr(self.inner, name)

        async def delete_before(self, tier: int, at: int) -> int:
            raise exc.infrastructure("disk went away")

    state = MockState()
    ctx = context_from_modules(MockDepsModule(state=state))
    spec = SeriesSpec(name="flaky", encryption="none")
    rows = FailingDrops(MockSeriesRows(state_store=state, name="flaky"))
    series = series_engine(ctx, spec, rows)  # type: ignore[arg-type]
    t0 = datetime(2026, 11, 1, tzinfo=UTC)

    await series.append(t0, {"a": 1.0})  # the compaction after it fails, and is only logged

    out = await series.range(lambda key: key, t0, t0 + timedelta(hours=1), timedelta(hours=1))
    assert out["a"][0].n == 1

    with pytest.raises(CoreException):
        await series.compact(t0 + timedelta(hours=1))  # asked for directly, it raises


async def test_a_store_set_aside_keeps_its_rows() -> None:
    state = MockState()
    rows = MockSeriesRows(state_store=state, name="kept")
    await rows.insert(0, 1, b"blob")

    await rows.set_aside("canary mismatch")

    assert await rows.get(0, 1) is None
    assert state.series_set_aside["kept"] == [("canary mismatch", {(0, 1): b"blob"}, {})]


async def test_an_unreachable_key_backend_sets_nothing_aside() -> None:
    from datetime import UTC, datetime, timedelta

    from forze.application.integrations.series import SeriesEngine
    from forze.base.exceptions import CoreException, exc

    class Unreachable:
        """A keyring whose backend answers ``not_found`` for a reason other than a lost key."""

        async def encrypt(self, plaintext: bytes, *, tenant: object, aad: bytes = b"") -> bytes:
            return b"FZEv" + plaintext

        async def decrypt(self, blob: bytes, *, aad: bytes = b"", tenant: object = None) -> bytes:
            raise exc.not_found("KMS key could not be resolved", code="core.crypto.kms_unreachable")

    state = MockState()
    rows = MockSeriesRows(state_store=state, name="outage")
    await rows.insert(-1, 0, b"FZEv-a-sealed-canary")
    engine = SeriesEngine(spec=SeriesSpec(name="outage"), rows=rows, cipher=Unreachable())  # type: ignore[arg-type]
    t0 = datetime(2026, 11, 1, tzinfo=UTC)

    with pytest.raises(CoreException) as refused:
        await engine.range(lambda key: key, t0, t0 + timedelta(hours=1), timedelta(hours=1))

    assert refused.value.code == "core.crypto.kms_unreachable"
    assert "outage" not in state.series_set_aside
    assert await rows.get(-1, 0) == b"FZEv-a-sealed-canary"


async def test_a_rollup_cut_short_keeps_its_loss_for_the_next_call() -> None:
    from datetime import UTC, datetime, timedelta

    from forze.base.exceptions import CoreException, exc

    class FirstRollupFails:
        """The mock's rows, except that the first rollup insert fails."""

        def __init__(self, inner: MockSeriesRows) -> None:
            self.inner = inner
            self.failed = False

        def __getattr__(self, name: str) -> object:
            return getattr(self.inner, name)

        async def insert(self, tier: int, at: int, blob: bytes) -> bool:
            if tier > 0 and not self.failed:
                self.failed = True
                raise exc.infrastructure("disk full")

            return await self.inner.insert(tier, at, blob)

    state = MockState()
    rows = FirstRollupFails(MockSeriesRows(state_store=state, name="cut"))
    spec = SeriesSpec(name="cut", encryption="none")
    series = series_engine(context_from_modules(MockDepsModule(state=state)), spec, rows)  # type: ignore[arg-type]
    t0 = datetime(2026, 11, 1, tzinfo=UTC)
    await series.compact(t0)  # the store is probed before its rows are damaged
    await rows.insert(0, int(t0.timestamp()), b"damaged")
    await rows.insert(0, int(t0.timestamp()) + 60, b"also damaged")

    with pytest.raises(CoreException):
        await series.compact(t0 + timedelta(hours=1))

    assert await rows.get(0, int(t0.timestamp())) == b"damaged", "nothing moved before the rollup"

    report = await series.compact(t0 + timedelta(hours=1))
    assert report.quarantined == {0: 2}
    import zlib

    from forze.application.integrations.series.codec import decode_rollup

    rollup = state.series_rows["cut"][3600, int(t0.timestamp())]
    assert decode_rollup(zlib.decompress(rollup), relative_accuracy=0.05) == (2, {})


async def test_a_reset_keeps_each_store_lock_and_probes_again() -> None:
    from datetime import UTC, datetime

    state = MockState()
    ctx = context_from_modules(MockDepsModule(state=state))
    spec = SeriesSpec(name="reset", encryption="none")
    rows = MockSeriesRows(state_store=state, name="reset")
    await series_engine(ctx, spec, rows).append(datetime(2026, 11, 1, tzinfo=UTC), {"a": 1.0})
    before = rows.state

    state.clear()

    after = rows.state
    assert after is before and after.lock is before.lock, "an append holding it keeps it"
    assert after.probed is None, "the emptied store is probed again"


async def test_a_restore_makes_every_store_probe_again(tmp_path: object) -> None:
    from datetime import UTC, datetime
    from pathlib import Path

    from forze_mock.persistence import MockStatePersistence

    state = MockState()
    rows = MockSeriesRows(state_store=state, name="restored")
    spec = SeriesSpec(name="restored", encryption="none")
    await series_engine(context_from_modules(MockDepsModule(state=state)), spec, rows).append(
        datetime(2026, 11, 1, tzinfo=UTC), {"a": 1.0}
    )
    persistence = MockStatePersistence(path=Path(str(tmp_path)) / "series.state")
    persistence.save(state)
    assert rows.state.probed is not None

    assert persistence.load(state)

    assert rows.state.probed is None, "the restored rows may be of another shape"
