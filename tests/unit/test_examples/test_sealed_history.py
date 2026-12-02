"""Sealed history recipe — locked keys refuse, unlocked rounds read back hourly (no Docker)."""

from __future__ import annotations

from pathlib import Path

import pytest

from examples.recipes.sealed_history.app import hourly, record_three_hours, runtime
from forze.base.exceptions import CoreException
from forze_kms.local import LockableKeyManagement


async def test_history_is_sealed_locked_and_read_back_hourly(tmp_path: Path) -> None:
    kms = LockableKeyManagement()
    rt = runtime(tmp_path, kms)

    async with rt.scope():
        ctx = rt.get_context()

        with pytest.raises(CoreException) as locked:
            await hourly(ctx)

        assert locked.value.code == "core.crypto.locked"

        kms.unlock({"k1": bytes(32)})
        await record_three_hours(ctx)
        out = await hourly(ctx)

    assert [b.n for b in out["api.latency_ms"]] == [60, 60, 60]
    assert [b.mean for b in out["api.ok"]] == pytest.approx([58 / 60] * 3)
    assert b"api.latency_ms" not in (tmp_path / "health.db").read_bytes(), "sealed at rest"
