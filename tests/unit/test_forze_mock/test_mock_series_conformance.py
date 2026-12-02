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
from tests.support.series_conformance import MASTER, SERIES_BATTERY, Check, SeriesHarness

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
    await check(harness)
