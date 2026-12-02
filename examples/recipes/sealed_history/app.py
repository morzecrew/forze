"""Recipe: keep an app's own history sealed beside its state, in one SQLite file.

A series stores rounds of numbers, ``{key: value}`` at a second, sealed per row by the
keyring, and reads them back as one summary per step. Here the keys live in a
``LockableKeyManagement`` that boots locked: history refuses with ``core.crypto.locked``
until the operator unlocks it, as every other sealed store does.

Run it:  uv run python -m examples.recipes.sealed_history.app   (no infra: a temp directory)
Exercised by tests/unit/test_examples/test_sealed_history.py.
"""

from __future__ import annotations

import asyncio
import tempfile
from datetime import UTC, datetime, timedelta
from pathlib import Path

import structlog

from forze.application.contracts.crypto import KeyRef, StaticKeyDirectory
from forze.application.contracts.series import Bucket, SeriesSpec
from forze.application.execution import (
    CryptoDepsModule,
    DepsRegistry,
    ExecutionContext,
    ExecutionRuntime,
    LifecyclePlan,
)
from forze.base.exceptions import CoreException
from forze.base.logging import configure_logging
from forze.base.logging.constants import LogLevel
from forze_kms.local import LockableKeyManagement
from forze_sqlite import SqliteClient, SqliteDepsModule, sqlite_lifecycle_step

_LOGGER_NAME = "sealed_history"
log = structlog.get_logger(_LOGGER_NAME)


def _setup_logging(level: LogLevel) -> None:
    # Only when run as a script, so imports and tests leave global logging alone.
    configure_logging(level=level, logger_names=[_LOGGER_NAME, "forze"])


# --8<-- [start:scenario]
HEALTH = SeriesSpec(name="health")  # raw rounds 7 days, hourly rollups 90 days, sealed
START = datetime(2026, 11, 1, tzinfo=UTC)


def runtime(directory: Path, kms: LockableKeyManagement) -> ExecutionRuntime:
    return ExecutionRuntime(
        deps=DepsRegistry.from_modules(
            CryptoDepsModule(kms=kms, directory=StaticKeyDirectory(KeyRef(key_id="k1"))),
            SqliteDepsModule(client=SqliteClient(directory=directory), series=["health"]),
        ).freeze(),
        lifecycle=LifecyclePlan.from_steps(sqlite_lifecycle_step()).freeze(),
    )


async def record_three_hours(ctx: ExecutionContext) -> None:
    for minute in range(180):
        await ctx.series.command(HEALTH).append(
            START + timedelta(minutes=minute),
            {"api.latency_ms": 20.0 + minute % 60, "api.ok": 0.0 if minute % 30 == 0 else 1.0},
        )


async def hourly(ctx: ExecutionContext) -> dict[str, list[Bucket]]:
    return await ctx.series.query(HEALTH).range(
        lambda key: key if key.startswith("api.") else None,
        START,
        START + timedelta(hours=3),
        timedelta(hours=1),
    )


# --8<-- [end:scenario]


async def main() -> None:
    kms = LockableKeyManagement()

    with tempfile.TemporaryDirectory() as directory:
        rt = runtime(Path(directory), kms)

        async with rt.scope():
            ctx = rt.get_context()

            try:
                await hourly(ctx)

            except CoreException as locked:
                log.info("history refuses while the keys are locked", code=locked.code)

            kms.unlock({"k1": bytes(32)})  # in an app: PassphraseKeyFile.unlock(passphrase)
            await record_three_hours(ctx)

            for name, buckets in (await hourly(ctx)).items():
                for bucket in buckets:
                    log.info(name, at=bucket.at.isoformat(), n=bucket.n, mean=bucket.mean, p90=bucket.quantiles[0.9])


if __name__ == "__main__":
    _setup_logging("info")
    asyncio.run(main())
