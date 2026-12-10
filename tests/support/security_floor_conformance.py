"""The security floor records on every document store: one battery, each leg runs it unchanged.

A leg hands each check a context whose ``security_floor`` route is fresh, tenant-global and
backed by its store, with an audit sink bound (:func:`audit_deps`). The records are keyed by
the UUIDv5 of their name, so a first write is the same row in every process; a later write is
``rev``-checked, so of two writers that read the same revision exactly one wins.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import timedelta
from uuid import UUID

import pytest

from forze.application.contracts.audit import AuditDepKey, AuditEntry
from forze.application.contracts.authn import AuthnIdentity
from forze.application.contracts.crypto import (
    SecurityFloorState,
    floor_record_id,
    keyset_floor_name,
    migration_floor_name,
)
from forze.application.contracts.deps import Deps
from forze.application.execution import ExecutionContext
from forze.application.execution.crypto import floor as floor_exec
from forze.application.execution.crypto.floor import (
    grant_recovery,
    init_security_floor,
    raise_named_floor,
    raise_security_floor,
    read_floor_record,
    read_named_floor,
)
from forze.base.exceptions import CoreException

# ----------------------- #

Check = Callable[[ExecutionContext], Awaitable[None]]

OPERATOR = UUID("00000000-0000-4000-8000-0000000000ab")
_GCM = "fzev1/aes-256-gcm"


class _Audit:
    async def record(self, entry: AuditEntry) -> None:
        pass


def audit_deps() -> Deps:
    """An audit sink that keeps nothing, so a grant can be written."""

    return Deps.plain({AuditDepKey: lambda ctx: _Audit()})


def _state() -> SecurityFloorState:
    return SecurityFloorState(policy_epoch=5)


# ....................... #


async def a_record_round_trips(ctx: ExecutionContext) -> None:
    floor = _state()

    with ctx.inv_ctx.bind_identity(authn=AuthnIdentity(principal_id=OPERATOR)):
        first = await init_security_floor(ctx, floor, reason="first")
        await raise_security_floor(ctx, floor, to=3, withdraw=[("issue", _GCM)], reason="r")
        await grant_recovery(
            ctx,
            floor,
            readmit=[("issue", _GCM)],
            expires=timedelta(hours=1),
            verified=True,
            reason="restore",
        )

    read = await read_floor_record(ctx, "security_epoch")

    assert first.id == floor_record_id("security_epoch")
    assert read is not None
    assert (read.epoch, read.withdrawn, read.raised_by) == (3, {"issue": [_GCM]}, OPERATOR)
    assert [(g.readmit, g.granted_by) for g in read.grants] == [({"issue": [_GCM]}, OPERATOR)]


async def a_second_first_write_conflicts(ctx: ExecutionContext) -> None:
    floor = _state()
    await init_security_floor(ctx, floor, reason="first")

    with pytest.raises(CoreException) as caught:
        await init_security_floor(ctx, floor, reason="again")

    assert caught.value.code == "core.crypto.floor_record_exists"


async def of_two_writers_one_wins(ctx: ExecutionContext) -> None:
    floor = _state()
    await init_security_floor(ctx, floor, reason="first")
    stale = await read_floor_record(ctx, "security_epoch")
    await raise_security_floor(ctx, floor, to=3, reason="first writer")

    with pytest.raises(CoreException) as caught:
        await floor_exec._write(ctx, "security_epoch", stale, epoch=4, reason="second writer")  # pyright: ignore[reportPrivateUsage]

    held = await read_floor_record(ctx, "security_epoch")

    assert caught.value.code == "revision_mismatch"
    assert held is not None and held.epoch == 3


async def named_floors_stand_apart(ctx: ExecutionContext) -> None:
    keyset, migration = keyset_floor_name("partners"), migration_floor_name("orders")

    await raise_named_floor(ctx, keyset, 2, reason="rotated")
    await raise_named_floor(ctx, migration, 1, reason="swept")

    with pytest.raises(CoreException) as caught:
        await raise_named_floor(ctx, keyset, 1, reason="replayed")

    assert caught.value.code == "core.crypto.floor_regression"
    assert (await read_named_floor(ctx, keyset), await read_named_floor(ctx, migration)) == (2, 1)
    assert await read_floor_record(ctx, "security_epoch") is None


SECURITY_FLOOR_BATTERY: tuple[Check, ...] = (
    a_record_round_trips,
    a_second_first_write_conflicts,
    of_two_writers_one_wins,
    named_floors_stand_apart,
)
