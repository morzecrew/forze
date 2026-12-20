"""The floor one process holds: it only rises, a withdrawal it has seen stays withdrawn, and a
grant's expiry is enforced at the first operation past it, with no I/O.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any
from uuid import uuid4

import pytest

from forze.application.contracts.crypto import (
    RecoveryGrant,
    SecurityFloorRecord,
    SecurityFloorState,
    floor_record_id,
    keyset_floor_name,
    migration_floor_name,
)
from forze.application.contracts.crypto.floor import (
    check_floor_name,
    check_reason,
    parse_suite_pair,
)
from forze.base.exceptions import CoreException
from forze.base.primitives import utcnow
from tests.support.security_floor import advance_floor_clock
from tests.support.security_floor import floor_record as _record

# ----------------------- #

_GCM = "fzev1/aes-256-gcm"
_CHACHA = "fzev1/chacha20-poly1305"


class _Ring:
    def __init__(self) -> None:
        self.revoked = 0

    def revoke(self) -> None:
        self.revoked += 1


def _grant(
    *,
    admit_epoch: int | None = None,
    readmit: dict[str, list[str]] | None = None,
    lasting: timedelta = timedelta(hours=1),
    granted_at: datetime | None = None,
) -> RecoveryGrant:
    at = granted_at or utcnow()

    return RecoveryGrant(
        admit_epoch=admit_epoch,
        readmit=readmit or {},
        expires_at=at + lasting,
        granted_at=at,
        granted_by=uuid4(),
        reason="restore",
    )


def _code(info: pytest.ExceptionInfo[CoreException]) -> str:
    return info.value.code


# ....................... #


class TestRecordNames:
    def test_a_keyset_and_a_migration_record_are_named_by_kind(self) -> None:
        assert keyset_floor_name("partners") == "keyset:partners"
        assert migration_floor_name("orders") == "migration:orders"

    @pytest.mark.parametrize("name", ["epoch", "keyset:", "keyset:  ", "migration:" + "x" * 200])
    def test_anything_else_is_refused(self, name: str) -> None:
        with pytest.raises(CoreException) as caught:
            check_floor_name(name)

        assert _code(caught) == "core.crypto.floor_input_invalid"

    def test_a_record_id_is_the_same_in_every_process_and_one_per_name(self) -> None:
        assert floor_record_id("security_epoch") == floor_record_id("security_epoch")
        assert floor_record_id("keyset:a") != floor_record_id("keyset:b")


class TestInputs:
    def test_a_suite_pair_parses(self) -> None:
        assert parse_suite_pair(f"issue:{_GCM}") == ("issue", _GCM)

    @pytest.mark.parametrize("text", ["issue", f"sign:{_GCM}", "read:fzev1/rot13", ":"])
    def test_a_malformed_pair_is_refused_without_echoing_it(self, text: str) -> None:
        with pytest.raises(CoreException) as caught:
            parse_suite_pair(text)

        assert _code(caught) == "core.crypto.floor_input_invalid"
        assert "rot13" not in caught.value.summary

    @pytest.mark.parametrize("reason", ["", "   ", "x" * 201])
    def test_a_reason_is_one_to_two_hundred_characters(self, reason: str) -> None:
        with pytest.raises(CoreException):
            check_reason(reason)


class TestGrantLiveness:
    def test_a_grant_counts_until_it_expires(self) -> None:
        grant = _grant(admit_epoch=2)

        assert grant.live(utcnow(), timedelta(hours=72))
        assert not grant.live(grant.expires_at, timedelta(hours=72))

    def test_a_grant_written_in_the_future_is_ignored(self) -> None:
        grant = _grant(admit_epoch=2, granted_at=utcnow() + timedelta(minutes=5))

        assert not grant.live(utcnow(), timedelta(hours=72))

    def test_a_grant_spanning_more_than_the_ceiling_is_ignored(self) -> None:
        grant = _grant(admit_epoch=2, lasting=timedelta(hours=73))

        assert not grant.live(utcnow(), timedelta(hours=72))


# ....................... #


class TestStartup:
    def test_no_record_under_a_declared_floor_is_refused(self) -> None:
        state = SecurityFloorState(declared=3, policy_epoch=3)

        with pytest.raises(CoreException) as caught:
            state.apply(None, now=utcnow())

        assert _code(caught) == "core.crypto.floor_record_missing"

    def test_no_record_and_no_declared_floor_is_uninitialized_and_refuses_nothing(self) -> None:
        state = SecurityFloorState(policy_epoch=3)

        state.apply(None, now=utcnow())

        assert state.status == "uninitialized"
        assert not state.restricting

    def test_the_floor_is_the_highest_witness(self) -> None:
        state = SecurityFloorState(declared=2, policy_epoch=4)

        state.apply(_record(3), now=utcnow())

        assert (state.status, state.epoch) == ("persisted", 3)

        state = SecurityFloorState(declared=4, policy_epoch=4)
        state.apply(_record(3), now=utcnow())

        assert state.epoch == 4

    def test_a_later_startup_keeps_what_the_process_held(self) -> None:
        state = SecurityFloorState(policy_epoch=4)
        state.apply(_record(4, withdrawn={"issue": [_GCM]}), now=utcnow())

        # A runtime scope entered again, over a store restored from an older backup.
        state.apply(_record(3), now=utcnow())

        assert state.epoch == 4
        with pytest.raises(CoreException) as caught:
            state.admit("issue", _GCM)
        assert _code(caught) == "core.crypto.policy_denied"

    @pytest.mark.parametrize(
        "later",
        [_record(4), _record(3, withdrawn={"issue": [_GCM]})],
        ids=["raise", "withdrawal-at-the-same-epoch"],
    )
    def test_a_later_startup_that_finds_it_tighter_revokes_as_a_refresh_does(
        self, later: SecurityFloorRecord
    ) -> None:
        ring = _Ring()
        state = SecurityFloorState(policy_epoch=5)
        state.attach(ring)
        state.apply(_record(3), now=utcnow())

        assert (state.revision, ring.revoked) == (0, 0)  # the first read held nothing before

        state.apply(later, now=utcnow())  # a runtime scope entered again

        assert (state.revision, ring.revoked) == (1, 1)

    def test_a_policy_below_the_persisted_floor_is_refused(self) -> None:
        state = SecurityFloorState(policy_epoch=2)

        with pytest.raises(CoreException) as caught:
            state.apply(_record(3), now=utcnow())

        assert _code(caught) == "core.crypto.policy_below_floor"
        assert caught.value.kind.value == "configuration"

    def test_a_grant_for_that_epoch_admits_it_and_another_epoch_does_not(self) -> None:
        state = SecurityFloorState(policy_epoch=2)
        state.apply(_record(3, grants=(_grant(admit_epoch=2),)), now=utcnow())

        assert not state.below
        assert state.restricting  # its expiry is watched

        with pytest.raises(CoreException):
            SecurityFloorState(policy_epoch=1).apply(
                _record(3, grants=(_grant(admit_epoch=2),)), now=utcnow()
            )

    @pytest.mark.parametrize(
        "grant",
        [
            _grant(admit_epoch=2, granted_at=utcnow() + timedelta(hours=1)),
            _grant(admit_epoch=2, lasting=timedelta(hours=100)),
            _grant(admit_epoch=2, granted_at=utcnow() - timedelta(hours=2)),
        ],
        ids=["future", "over-long", "expired"],
    )
    def test_a_grant_that_does_not_count_admits_nothing(self, grant: RecoveryGrant) -> None:
        state = SecurityFloorState(policy_epoch=2)

        with pytest.raises(CoreException) as caught:
            state.apply(_record(3, grants=(grant,)), now=utcnow())

        assert _code(caught) == "core.crypto.policy_below_floor"


class TestWithdrawals:
    def test_a_withdrawn_suite_refuses_its_operation_and_only_that_one(self) -> None:
        state = SecurityFloorState(policy_epoch=3)
        state.apply(_record(3, withdrawn={"issue": [_GCM]}), now=utcnow())

        with pytest.raises(CoreException) as caught:
            state.admit("issue", _GCM)

        assert _code(caught) == "core.crypto.policy_denied"
        state.admit("read", _GCM)
        state.admit("issue", _CHACHA)

    def test_a_label_names_its_suite_and_one_outside_the_table_names_none(self) -> None:
        state = SecurityFloorState(policy_epoch=3)
        state.apply(_record(3, withdrawn={"read": [_GCM]}), now=utcnow())

        with pytest.raises(CoreException):
            state.admit_label("read", "AES-256-GCM", chunked=False)

        state.admit_label("read", "ROT13", chunked=False)

        below = SecurityFloorState(policy_epoch=3)
        below.apply(_record(3), now=utcnow())
        below.observe(_record(4), now=utcnow())

        with pytest.raises(CoreException) as caught:
            below.admit_label("read", "ROT13", chunked=False)

        assert _code(caught) == "core.crypto.policy_below_floor"

    def test_a_grant_readmits_a_withdrawn_pair(self) -> None:
        state = SecurityFloorState(policy_epoch=3)
        grant = _grant(readmit={"issue": [_GCM]})
        state.apply(_record(3, withdrawn={"issue": [_GCM]}, grants=(grant,)), now=utcnow())

        state.admit("issue", _GCM)


class TestTheRatchet:
    def _held(self, ring: _Ring, record: SecurityFloorRecord | None = None) -> SecurityFloorState:
        state = SecurityFloorState(policy_epoch=5)
        state.attach(ring)
        state.apply(record or _record(3), now=utcnow())

        return state

    def test_a_lower_read_is_ignored(self) -> None:
        ring = _Ring()
        state = self._held(ring)

        assert not state.observe(_record(1), now=utcnow())
        assert (state.epoch, state.revision, ring.revoked) == (3, 0, 0)

    def test_a_missing_record_keeps_the_floor(self) -> None:
        ring = _Ring()
        state = self._held(ring)

        assert not state.observe(None, now=utcnow())
        assert state.epoch == 3

    def test_a_raise_moves_the_revision_and_revokes_every_keyring(self) -> None:
        ring, other = _Ring(), _Ring()
        state = self._held(ring)
        state.attach(other)

        assert state.observe(_record(4), now=utcnow())
        assert (state.epoch, state.revision, ring.revoked, other.revoked) == (4, 1, 1, 1)

    def test_a_withdrawal_at_an_unchanged_epoch_moves_the_revision(self) -> None:
        ring = _Ring()
        state = self._held(ring)

        assert state.observe(_record(3, withdrawn={"read": [_CHACHA]}), now=utcnow())
        assert (state.epoch, state.revision, ring.revoked) == (3, 1, 1)

    def test_a_withdrawal_dropped_from_the_store_stays_withdrawn(self) -> None:
        ring = _Ring()
        state = self._held(ring, _record(3, withdrawn={"issue": [_GCM]}))

        assert not state.observe(_record(3), now=utcnow())

        with pytest.raises(CoreException):
            state.admit("issue", _GCM)

    def test_a_raise_above_the_policy_leaves_the_process_below_and_not_ready(self) -> None:
        state = SecurityFloorState(policy_epoch=3)
        state.apply(_record(3), now=utcnow())

        state.observe(_record(4), now=utcnow())

        assert state.below
        with pytest.raises(CoreException) as caught:
            state.admit("read", _GCM)
        assert _code(caught) == "core.crypto.policy_below_floor"


class TestGrantExpiryInARunningProcess:
    async def test_past_its_expiry_the_next_operation_refuses_and_readiness_turns_off(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        state = SecurityFloorState(policy_epoch=2)
        state.apply(_record(3, grants=(_grant(admit_epoch=2),)), now=utcnow())
        state.admit("issue", _GCM)
        assert await state.health() == ("ok", True)

        advance_floor_clock(monkeypatch, timedelta(hours=2))

        with pytest.raises(CoreException) as caught:
            state.admit("issue", _GCM)

        assert _code(caught) == "core.crypto.policy_below_floor"
        assert (await state.health())[1] is False

    async def test_readiness_alone_drops_an_expired_grant(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        state = SecurityFloorState(policy_epoch=2)
        state.apply(_record(3, grants=(_grant(admit_epoch=2),)), now=utcnow())

        advance_floor_clock(monkeypatch, timedelta(hours=2))

        assert await state.health() == ("crypto policy below the security floor", False)
        assert state.below

    def test_an_expired_readmit_withdraws_its_pair_again_as_a_new_withdrawal(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        ring = _Ring()
        state = SecurityFloorState(policy_epoch=3)
        state.attach(ring)
        grant = _grant(readmit={"issue": [_GCM]})
        state.apply(_record(3, withdrawn={"issue": [_GCM]}, grants=(grant,)), now=utcnow())
        state.admit("issue", _GCM)

        advance_floor_clock(monkeypatch, timedelta(hours=2))

        with pytest.raises(CoreException):
            state.admit("issue", _GCM)

        assert (state.revision, ring.revoked) == (1, 1)

    def test_an_expired_epoch_grant_revokes_as_a_raise_does(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        ring = _Ring()
        state = SecurityFloorState(policy_epoch=2)
        state.attach(ring)
        state.apply(_record(3, grants=(_grant(admit_epoch=2),)), now=utcnow())

        advance_floor_clock(monkeypatch, timedelta(hours=2))

        with pytest.raises(CoreException):
            state.admit("issue", _GCM)

        assert (state.revision, ring.revoked) == (1, 1)

    @pytest.mark.parametrize(
        "grant",
        [{"admit_epoch": 2}, {"readmit": {"issue": [_GCM]}}],
        ids=["epoch", "readmit"],
    )
    def test_a_refresh_read_that_finds_a_grant_expired_revokes(
        self, monkeypatch: pytest.MonkeyPatch, grant: dict[str, Any]
    ) -> None:
        ring = _Ring()
        state = SecurityFloorState(policy_epoch=2 if "admit_epoch" in grant else 3)
        state.attach(ring)
        record = _record(3, withdrawn={"issue": [_GCM]}, grants=(_grant(**grant),))
        state.apply(record, now=utcnow())

        advance_floor_clock(monkeypatch, timedelta(hours=2))
        state.observe(record, now=utcnow() + timedelta(hours=2))

        assert (state.revision, ring.revoked) == (1, 1)

    def test_off_the_loop_an_expired_grant_is_judged_as_held_and_revokes_nothing(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        ring = _Ring()
        state = SecurityFloorState(policy_epoch=3)
        state.attach(ring)
        grant = _grant(readmit={"issue": [_GCM]})
        state.apply(_record(3, withdrawn={"issue": [_GCM]}, grants=(grant,)), now=utcnow())

        advance_floor_clock(monkeypatch, timedelta(hours=2))
        state.admit("issue", _GCM, expire=False)

        assert (state.revision, ring.revoked) == (0, 0)

        with pytest.raises(CoreException):
            state.admit("issue", _GCM)

        assert (state.revision, ring.revoked) == (1, 1)

    def test_an_unrestricting_floor_is_never_asked(self) -> None:
        state = SecurityFloorState(policy_epoch=3)
        state.apply(_record(3), now=utcnow())

        assert not state.restricting


def test_it_carries_no_key_or_tenant() -> None:
    fields: dict[str, Any] = SecurityFloorRecord.model_fields

    assert "tenant_id" not in fields
    assert not any("key" in name for name in fields)
