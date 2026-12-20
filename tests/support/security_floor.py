"""A ``security_epoch`` record as a store returns it, for tests that feed a floor directly, a
recovery grant to put in one, and a clock moved forward for the floor alone."""

from __future__ import annotations

from datetime import timedelta
from uuid import uuid4

import pytest

from forze.application.contracts.crypto import (
    RecoveryGrant,
    SecurityFloorRecord,
    floor_record_id,
)
from forze.application.contracts.crypto import floor as floor_contracts
from forze.application.execution.crypto import floor as floor_exec
from forze.base.primitives import monotonic, utcnow

# ----------------------- #


def floor_record(
    epoch: int = 3,
    *,
    withdrawn: dict[str, list[str]] | None = None,
    grants: tuple[RecoveryGrant, ...] = (),
) -> SecurityFloorRecord:
    """The ``security_epoch`` record at *epoch*, with *withdrawn* pairs and *grants*."""

    now = utcnow()

    return SecurityFloorRecord(
        id=floor_record_id("security_epoch"),
        rev=1,
        created_at=now,
        last_update_at=now,
        name="security_epoch",
        epoch=epoch,
        withdrawn=withdrawn or {},
        grants=list(grants),
        raised_at=now,
        reason="incident",
    )


def epoch_grant(admit_epoch: int, *, lasting: timedelta = timedelta(hours=1)) -> RecoveryGrant:
    """A recovery grant admitting *admit_epoch* from now, for *lasting*."""

    now = utcnow()

    return RecoveryGrant(
        admit_epoch=admit_epoch,
        expires_at=now + lasting,
        granted_at=now,
        granted_by=uuid4(),
        reason="restore",
    )


def advance_floor_clock(monkeypatch: pytest.MonkeyPatch, by: timedelta) -> None:
    """Move both clocks the floor reads, and the startup step's, past *by*."""

    later = monotonic() + by.total_seconds()
    now = utcnow() + by
    monkeypatch.setattr(floor_contracts, "monotonic", lambda: later)
    monkeypatch.setattr(floor_contracts, "utcnow", lambda: now)
    monkeypatch.setattr(floor_exec, "utcnow", lambda: now)
