"""The passkey scenarios over the mock document store, as Postgres and Mongo run them."""

from __future__ import annotations

import pytest

pytest.importorskip("fido2")

from forze.application.execution import ExecutionContext
from forze.testing import context_from_deps
from forze_mock import MockDepsModule, MockState
from tests.support.webauthn_conformance import (
    run_bound_assertion_scenario,
    run_concurrent_duplicate_scenario,
    run_concurrent_login_scenario,
    run_enrolment_race_scenario,
    run_paging_scenario,
    run_passkey_scenario,
    run_refused_enrolment_registration_scenario,
    run_relying_party_scenario,
)

pytestmark = pytest.mark.unit

# ----------------------- #


def _context(state: MockState | None = None) -> ExecutionContext:
    return context_from_deps(MockDepsModule(state=state or MockState())())


async def test_register_log_in_revoke_and_deactivate() -> None:
    await run_passkey_scenario(_context())


async def test_concurrent_logins_of_one_passkey() -> None:
    await run_concurrent_login_scenario(_context())


async def test_a_concurrent_duplicate_credential_is_refused() -> None:
    await run_concurrent_duplicate_scenario(_context())


async def test_a_list_past_one_page() -> None:
    await run_paging_scenario(_context())


async def test_a_bound_check_after_a_first_factor() -> None:
    await run_bound_assertion_scenario(_context())


async def test_one_enrolment_ticket_verified_twice_at_once_stores_one_passkey() -> None:
    await run_enrolment_race_scenario(_context())


async def test_a_refused_enrolment_registration_keeps_its_ceremony_in_a_transaction() -> None:
    await run_refused_enrolment_registration_scenario(_context(), "default")


async def test_each_passkey_keeps_its_relying_party_and_a_row_without_one_is_the_primarys() -> None:
    state = MockState()

    async def forget_rp_id(credential_id: str) -> None:
        # The key taken out of the stored row, as a passkey stored before it existed.
        (row,) = (
            row
            for rows in state.documents.values()
            for row in rows.values()
            if row.get("credential_id") == credential_id
        )
        del row["rp_id"]

    await run_relying_party_scenario(_context(state), forget_rp_id)
