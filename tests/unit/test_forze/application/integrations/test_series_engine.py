"""The series engine's paths the shared battery does not reach: wiring, policy, failures."""

from __future__ import annotations

import zlib
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from forze.application.contracts.crypto import KeyRef, StaticKeyDirectory
from forze.application.contracts.series import (
    SERIES_ROW_UNREADABLE_CODE,
    SERIES_SHAPE_CHANGED_CODE,
    SeriesSpec,
)
from forze.application.execution import CryptoDepsModule
from forze.application.execution.series import series_engine
from forze.application.integrations.series import SeriesEngine
from forze.base.exceptions import CoreException, ExceptionKind, exc
from forze.testing import context_from_modules
from forze_kms.local import LockableKeyManagement
from forze_mock import MockDepsModule
from forze_mock.adapters.series import MockSeriesRows
from forze_mock.state import MockState

# ----------------------- #

T0 = datetime(2026, 11, 1, tzinfo=UTC)
HOUR = timedelta(hours=1)


def _all(key: str) -> str:
    return key


def _crypto(**overrides: Any) -> CryptoDepsModule:
    kms = LockableKeyManagement()
    kms.unlock({"k1": bytes(32)})

    return CryptoDepsModule(kms=kms, directory=StaticKeyDirectory(KeyRef(key_id="k1")), **overrides)


async def test_ctx_series_resolves_the_mock_ports() -> None:
    ctx = context_from_modules(MockDepsModule())
    spec = SeriesSpec(name="wired", encryption="none")

    await ctx.series.command(spec).append(T0, {"a": 1.0})
    report = await ctx.series.admin(spec).compact(T0 + HOUR)
    out = await ctx.series.query(spec).range(_all, T0, T0 + HOUR, HOUR)

    assert report.rolled == {3600: 1}
    assert out["a"][0].n == 1


def test_a_reach_floor_refuses_only_an_unsealed_series() -> None:
    ctx = context_from_modules(MockDepsModule(), _crypto(required_reach="end_to_end"))
    rows = MockSeriesRows(state_store=MockState(), name="floor")

    with pytest.raises(CoreException) as refused:
        series_engine(ctx, SeriesSpec(name="floor", encryption="none"), rows)

    assert refused.value.code == "core.series.reach_floor"
    assert series_engine(ctx, SeriesSpec(name="floor"), rows).spec.seals


async def test_an_unsealed_store_read_by_a_sealed_spec_is_refused_not_set_aside() -> None:
    state = MockState()
    rows = MockSeriesRows(state_store=state, name="mode")
    plain = context_from_modules(MockDepsModule(state=state))
    await series_engine(plain, SeriesSpec(name="mode", encryption="none"), rows).append(T0, {"a": 1.0})

    sealed = context_from_modules(MockDepsModule(state=state), _crypto())

    with pytest.raises(CoreException) as refused:
        await series_engine(sealed, SeriesSpec(name="mode"), rows).range(_all, T0, T0 + HOUR, HOUR)

    assert refused.value.code == SERIES_SHAPE_CHANGED_CODE
    assert "mode" not in state.series_set_aside


async def test_a_row_that_opens_but_does_not_decode_is_unreadable() -> None:
    state = MockState()
    rows = MockSeriesRows(state_store=state, name="decode")
    series = series_engine(context_from_modules(MockDepsModule(state=state)), SeriesSpec(name="decode", encryption="none"), rows)
    await series.append(T0, {"a": 1.0})
    await rows.insert(0, int(T0.timestamp()) + 60, zlib.compress(b"not json"))

    with pytest.raises(CoreException) as refused:
        await series.range(_all, T0, T0 + HOUR, HOUR)

    assert refused.value.code == SERIES_ROW_UNREADABLE_CODE


class _Outage:
    """A keyring that seals, but whose backend is down when asked to open."""

    async def encrypt(self, plaintext: bytes, *, tenant: object, aad: bytes = b"") -> bytes:
        return b"FZEv" + plaintext

    async def decrypt(self, blob: bytes, *, aad: bytes = b"", tenant: object = None) -> bytes:
        if aad.endswith(b"/-1/0"):
            return blob[4:]  # the canary opens, so the store probes clean

        raise exc.infrastructure("KMS down", code="core.crypto.kms_down")


async def test_a_backend_failure_propagates_from_every_call_and_moves_nothing() -> None:
    state = MockState()
    rows = MockSeriesRows(state_store=state, name="down")
    series = SeriesEngine(spec=SeriesSpec(name="down"), rows=rows, cipher=_Outage())  # type: ignore[arg-type]
    await series.append(T0, {"a": 1.0})

    for call in (
        series.range(_all, T0, T0 + HOUR, HOUR),
        series.compact(T0 + HOUR),
        series.reencrypt(),
    ):
        with pytest.raises(CoreException) as failed:
            await call

        assert failed.value.code == "core.crypto.kms_down"

    assert await rows.get(0, int(T0.timestamp())) is not None
    assert state.series_quarantine.get("down", {}) == {}


async def test_reencrypt_counts_a_row_deleted_under_it_as_skipped() -> None:
    state = MockState()
    inner = MockSeriesRows(state_store=state, name="skip")

    class Vanishing:
        def __init__(self) -> None:
            self.inner = inner

        def __getattr__(self, name: str) -> object:
            return getattr(self.inner, name)

        async def replace(self, tier: int, at: int, blob: bytes) -> bool:
            return tier == -1 and await inner.replace(tier, at, blob)

    ctx = context_from_modules(MockDepsModule(state=state), _crypto())
    series = series_engine(ctx, SeriesSpec(name="skip"), Vanishing())  # type: ignore[arg-type]
    await series.append(T0, {"a": 1.0})

    report = await series.reencrypt()

    assert (report.rewritten, report.skipped_missing) == (1, 1)

    with pytest.raises(CoreException) as refused:
        await series.reencrypt(chunk_size=0)

    assert refused.value.kind is ExceptionKind.VALIDATION


async def test_reencrypt_moves_aside_a_row_that_opens_but_does_not_decode() -> None:
    state = MockState()
    rows = MockSeriesRows(state_store=state, name="sweep")
    ctx = context_from_modules(MockDepsModule(state=state))
    series = series_engine(ctx, SeriesSpec(name="sweep", encryption="none"), rows)
    await series.append(T0, {"a": 1.0})
    await series.compact(T0 + 2 * HOUR)
    await rows.insert(0, int(T0.timestamp()) + 60, zlib.compress(b"not json"))

    report = await series.reencrypt()

    assert (report.rewritten, report.quarantined) == (0, 1), "unsealed: swept, not rewritten"
    assert await rows.get(0, int(T0.timestamp()) + 60) is None


async def test_reencrypt_moves_aside_an_empty_stored_round() -> None:
    state = MockState()
    rows = MockSeriesRows(state_store=state, name="empty")
    ctx = context_from_modules(MockDepsModule(state=state))
    series = series_engine(ctx, SeriesSpec(name="empty", encryption="none"), rows)
    await series.append(T0, {"a": 1.0})
    await series.compact(T0 + 2 * HOUR)
    await rows.insert(0, int(T0.timestamp()) + 60, zlib.compress(b"{}"))

    report = await series.reencrypt()

    assert report.quarantined == 1, "an empty round would never roll up"
