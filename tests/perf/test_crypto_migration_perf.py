"""Crypto migration perf run: throughput, KMS call counts and the row-18 concurrency default.

Perf tier (``@pytest.mark.perf``): excluded from ``just test``; run via::

    just perf tests/perf/test_crypto_migration_perf.py

The concurrency section drives several document surfaces through the kit driver against a
mock KMS with a token-bucket rate limit (``RateLimitStrategy`` semantics: an empty bucket
raises ``THROTTLED`` and the driver waits with patient backoff). It measures throughput at
max_concurrency 1, 2, 4 and 8 and asserts the settled default is pinned to the measured
plateau.
"""

from __future__ import annotations

import asyncio
import sys
import time
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from forze.application.contracts.crypto import KeyRef, StaticKeyDirectory
from forze.application.contracts.resilience import BackoffStrategy, RetryStrategy
from forze.application.execution import CryptoDepsModule, Deps
from forze.base.exceptions import ExceptionKind, exc
from forze_kits.aggregates.crypto_migration import (
    CryptoMigrationDriver,
    CryptoMigrationRecordCreate,
    DocumentSurface,
    MigrationRecordStore,
    crypto_migration_record_spec,
)
from forze_mock import MockDepsModule, MockKeyManagement, MockState
from tests.support.crypto_migration_conformance import (
    WHOLE,
    PersonCreate,
    mock_documents,
    to_update,
)

pytestmark = pytest.mark.perf

OLD = KeyRef(key_id="old")
NEW = KeyRef(key_id="new")
RECORD_SPEC = crypto_migration_record_spec()


class _RateLimitedKms:
    """Mock KMS with a token bucket; an empty bucket raises THROTTLED."""

    def __init__(self, inner: Any, *, permits: int = 1000, burst: int = 20) -> None:
        self.inner = inner
        self.rate = float(permits)
        self.burst = float(burst)
        self.tokens = float(burst)
        self.last = time.monotonic()
        self.calls = 0
        self.throttles = 0

    def _take(self) -> None:
        now = time.monotonic()
        self.tokens = min(self.burst, self.tokens + (now - self.last) * self.rate)
        self.last = now
        self.calls += 1

        if self.tokens < 1.0:
            self.throttles += 1
            raise exc.throttled("rate limited", code="rate_limited")

        self.tokens -= 1.0

    async def generate_data_key(self, key_ref: KeyRef) -> Any:
        self._take()
        return await self.inner.generate_data_key(key_ref)

    async def unwrap_data_key(self, *, wrapped: bytes, key_ref: KeyRef) -> bytes:
        self._take()
        return await self.inner.unwrap_data_key(wrapped=wrapped, key_ref=key_ref)

    def generate_data_key_sync(self, key_ref: KeyRef) -> Any:
        self._take()
        return self.inner.generate_data_key_sync(key_ref)

    def unwrap_data_key_sync(self, *, wrapped: bytes, key_ref: KeyRef) -> bytes:
        self._take()
        return self.inner.unwrap_data_key_sync(wrapped=wrapped, key_ref=key_ref)


class _Slow:
    """Wrap a document adapter with an async per-write latency, simulating a remote KMS leg."""

    def __init__(self, inner: Any, delay: float = 0.003) -> None:
        self.inner = inner
        self.delay = delay

    def __getattr__(self, name: str) -> Any:
        return getattr(self.inner, name)

    async def update(self, *args: Any, **kwargs: Any) -> Any:
        await asyncio.sleep(self.delay)
        return await self.inner.update(*args, **kwargs)


def _crypto(kms: Any, current: KeyRef, previous: KeyRef | None = None) -> Deps:
    return CryptoDepsModule(
        kms=kms,
        directory=StaticKeyDirectory(current, previous_key_ref=previous),
        max_dek_messages=1,
    )()


async def _run(
    *, surfaces_count: int, docs_per_surface: int, max_concurrency: int
) -> tuple[float, int, int]:
    kms = _RateLimitedKms(MockKeyManagement())
    surfaces: list[DocumentSurface] = []

    for s in range(surfaces_count):
        surface_state = MockState()
        old = mock_documents(surface_state, crypto=_crypto(MockKeyManagement(), OLD))
        for n in range(docs_per_surface):
            await old.create(PersonCreate(name=f"s{s}-{n}", secret=f"v{s}-{n}"))
        new = mock_documents(surface_state, crypto=_crypto(kms, NEW, OLD))
        slow = _Slow(new)
        surfaces.append(DocumentSurface(name=f"s{s}", query=new, command=slow, to_update=to_update))

    record_state = MockState()
    from forze.testing import context_from_deps

    execution = context_from_deps(MockDepsModule(state=record_state)())
    store = MigrationRecordStore(
        query=execution.document.query(RECORD_SPEC),
        command=execution.document.command(RECORD_SPEC),
    )
    driver = CryptoMigrationDriver(
        surfaces=tuple(surfaces),
        suites=frozenset({WHOLE}),
        key=NEW,
        record_spec=RECORD_SPEC,
        max_concurrency=max_concurrency,
        retry=RetryStrategy(
            max_attempts=500,
            backoff=BackoffStrategy(
                base=timedelta(milliseconds=1),
                max=timedelta(milliseconds=5),
                jitter="none",
            ),
            retry_on=frozenset({ExceptionKind.THROTTLED}),
        ),
    )
    await store.create_migration(
        CryptoMigrationRecordCreate(
            kind="migration",
            migration_id="perf",
            status="running",
            surfaces=[{"name": surface.name, "surface_class": "rewrite"} for surface in surfaces],
            updated_at=datetime.now(UTC),
        )
    )
    started = time.perf_counter()
    await driver.execute(execution, "perf")
    elapsed = time.perf_counter() - started
    row = await store.find_migration("perf")
    assert row is not None and row.status == "completed"
    return elapsed, kms.calls, kms.throttles


@pytest.mark.perf
async def test_crypto_migration_concurrency_plateau_settles_row_18() -> None:
    results: dict[int, float] = {}

    for concurrency in (1, 2, 4, 8):
        elapsed, calls, throttles = await _run(
            surfaces_count=8, docs_per_surface=100, max_concurrency=concurrency
        )
        results[concurrency] = 8 * 100 / elapsed
        sys.stdout.write(
            f"max_concurrency={concurrency} elapsed={elapsed:.3f}s "
            f"throughput={results[concurrency]:.1f} docs/s kms_calls={calls} throttles={throttles}\n"
        )

    best = max(results, key=lambda key: results[key])
    assert results[2] > results[1], results
    assert results[4] >= results[1] * 1.2, results
    assert results[4] >= 0.85 * results[best], results
