"""SQLite series — the shared conformance battery, sealed and unsealed, on real files."""

from __future__ import annotations

from collections.abc import AsyncIterator
from pathlib import Path
from uuid import uuid4

import pytest

from forze.application.contracts.crypto import KeyRef, StaticKeyDirectory
from forze.application.contracts.series import SeriesSpec
from forze.application.execution import CryptoDepsModule
from forze.application.execution.series import series_engine
from forze.testing import context_from_modules
from forze_kms.local import LockableKeyManagement
from forze_mock import MockDepsModule
from forze_sqlite import SqliteClient, SqliteSeriesFile
from forze.base.primitives import FrozenTimeSource, bind_time_source
from tests.support.series_conformance import CLOCK, MASTER, SERIES_BATTERY, Check, SeriesHarness

# ----------------------- #


@pytest.fixture(params=[True, False], ids=["sealed", "unsealed"])
async def harness(request: pytest.FixtureRequest, tmp_path: Path) -> AsyncIterator[SeriesHarness]:
    run = uuid4().hex[:8]
    client = SqliteClient(directory=tmp_path)
    kms: LockableKeyManagement | None = None
    modules: list[object] = [MockDepsModule()]

    if request.param:
        kms = LockableKeyManagement()
        kms.unlock(dict(MASTER))
        modules.append(CryptoDepsModule(kms=kms, directory=StaticKeyDirectory(KeyRef(key_id="k1"))))

    ctx = context_from_modules(*modules)  # type: ignore[arg-type]

    def rows(spec: SeriesSpec) -> SqliteSeriesFile:
        return client.store(str(spec.name), SqliteSeriesFile, lambda path: SqliteSeriesFile(client=client, path=path))

    yield SeriesHarness(
        engine=lambda spec: series_engine(ctx, spec, rows(spec)),
        rows=rows,
        name=lambda label: f"{label}-{run}",
        kms=kms,
    )

    await client.close()


@pytest.mark.conformance(plane="series", engine="sqlite")
@pytest.mark.parametrize("check", SERIES_BATTERY, ids=lambda check: check.__name__)
async def test_series_battery(check: Check, harness: SeriesHarness) -> None:
    with bind_time_source(FrozenTimeSource(CLOCK)):
        await check(harness)
