"""The passkey scenarios over the mock document store, as Postgres and Mongo run them."""

from __future__ import annotations

import pytest

pytest.importorskip("fido2")

from forze.application.execution import ExecutionContext
from forze.testing import context_from_deps
from forze_mock import MockDepsModule
from tests.support.webauthn_conformance import (
    run_bound_assertion_scenario,
    run_concurrent_login_scenario,
    run_enrolment_race_scenario,
    run_paging_scenario,
    run_passkey_scenario,
    run_refused_enrolment_registration_scenario,
)

pytestmark = pytest.mark.unit

# ----------------------- #


def _context() -> ExecutionContext:
    return context_from_deps(MockDepsModule()())


async def test_register_log_in_revoke_and_deactivate() -> None:
    await run_passkey_scenario(_context())


async def test_concurrent_logins_of_one_passkey() -> None:
    await run_concurrent_login_scenario(_context())


async def test_a_list_past_one_page() -> None:
    await run_paging_scenario(_context())


async def test_a_bound_check_after_a_first_factor() -> None:
    await run_bound_assertion_scenario(_context())


async def test_one_enrolment_ticket_verified_twice_at_once_stores_one_passkey() -> None:
    await run_enrolment_race_scenario(_context())


async def test_a_refused_enrolment_registration_keeps_its_ceremony_in_a_transaction() -> None:
    await run_refused_enrolment_registration_scenario(_context(), "default")
