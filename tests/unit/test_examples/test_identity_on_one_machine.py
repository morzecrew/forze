"""Identity on one machine: locked keys refuse, a session outlives a restart, the lockout is
kept, and neither file shows a login (no Docker)."""

from __future__ import annotations

from pathlib import Path
from uuid import uuid4

import pytest

from examples.recipes.identity_on_one_machine.app import log_in, refresh, runtime, sign_up
from forze.base.exceptions import CoreException
from forze_kms.local import LockableKeyManagement

LOGIN = "ada.lovelace@analytical.example"
PASSWORD = "correct horse battery staple"


async def test_identity_is_sealed_locked_and_kept_across_a_restart(tmp_path: Path) -> None:
    kms = LockableKeyManagement()
    first = runtime(tmp_path, kms)
    assert "sqlite_counter_purge" in first.lifecycle.graph.steps, "lapsed counters are purged"
    assert "authn_session_purge" in first.lifecycle.graph.steps, "lapsed sessions are purged"

    async with first.scope():
        ctx = first.get_context()

        with pytest.raises(CoreException) as locked:
            await log_in(ctx, LOGIN, PASSWORD)

        assert locked.value.code == "core.crypto.locked"

        kms.unlock({"k1": bytes(32)})
        await sign_up(ctx, uuid4(), LOGIN, PASSWORD)
        tokens = await log_in(ctx, LOGIN, PASSWORD)

        for _ in range(3):
            with pytest.raises(CoreException):
                await log_in(ctx, LOGIN, "wrong")

    second = runtime(tmp_path, kms)

    async with second.scope():
        ctx = second.get_context()
        assert (await refresh(ctx, tokens)).access.token.token

        # The failures were counted in the counters file, so the lockout outlived the restart.
        with pytest.raises(CoreException) as kept:
            await log_in(ctx, LOGIN, PASSWORD)

        assert kept.value.code == "login_locked"

    raw = (tmp_path / "state.db").read_bytes() + (tmp_path / "state.counters.db").read_bytes()
    assert LOGIN.encode() not in raw, "sealed at rest"
