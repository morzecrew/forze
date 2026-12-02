"""The passkey scenarios on Mongo.

The mock leg is ``tests/unit/test_forze_identity/authn/test_webauthn_mock_store.py``.
"""

from __future__ import annotations

from uuid import uuid4

import pytest

from forze.application.contracts.document import DocumentCommandDepKey, DocumentQueryDepKey
from forze.application.execution import Deps, ExecutionContext
from forze_mongo.execution.deps import ConfigurableMongoDocument, MongoDocumentConfig
from forze_mongo.execution.deps.keys import MongoClientDepKey
from forze_mongo.kernel.client import MongoClient
from tests.support.execution_context import context_from_deps
from tests.support.webauthn_conformance import (
    WEBAUTHN_SPECS,
    run_bound_assertion_scenario,
    run_concurrent_login_scenario,
    run_enrolment_race_scenario,
    run_paging_scenario,
    run_passkey_scenario,
)

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

# ----------------------- #


def _context(mongo_client: MongoClient) -> ExecutionContext:
    db = f"passkeys_{uuid4().hex[:8]}"
    routes = {
        spec.name: ConfigurableMongoDocument(
            config=MongoDocumentConfig(read=(db, spec.name), write=(db, spec.name)),
        )
        for spec in WEBAUTHN_SPECS
    }

    return context_from_deps(
        Deps.plain({MongoClientDepKey: mongo_client}).merge(
            Deps.routed({DocumentQueryDepKey: routes, DocumentCommandDepKey: routes})
        )
    )


async def test_register_log_in_revoke_and_deactivate(mongo_client: MongoClient) -> None:
    await run_passkey_scenario(_context(mongo_client))


async def test_concurrent_logins_of_one_passkey(mongo_client: MongoClient) -> None:
    await run_concurrent_login_scenario(_context(mongo_client))


async def test_a_list_past_one_page(mongo_client: MongoClient) -> None:
    await run_paging_scenario(_context(mongo_client))


async def test_a_bound_check_after_a_first_factor(mongo_client: MongoClient) -> None:
    await run_bound_assertion_scenario(_context(mongo_client))


async def test_one_enrolment_ticket_verified_twice_at_once_stores_one_passkey(
    mongo_client: MongoClient,
) -> None:
    await run_enrolment_race_scenario(_context(mongo_client))
