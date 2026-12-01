"""The second-factor scenarios on Mongo.

The mock leg is ``tests/unit/test_forze_identity/authn/test_second_factor_mock_store.py``.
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
from tests.support.second_factor_conformance import (
    SECOND_FACTOR_SPECS,
    run_challenge_store_scenario,
    run_mfa_ticket_concurrency_scenario,
    run_recovery_concurrency_scenario,
    run_totp_concurrency_scenario,
)

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

# ----------------------- #


def _context(mongo_client: MongoClient) -> ExecutionContext:
    db = f"factors_{uuid4().hex[:8]}"
    routes = {
        spec.name: ConfigurableMongoDocument(
            config=MongoDocumentConfig(read=(db, spec.name), write=(db, spec.name)),
        )
        for spec in SECOND_FACTOR_SPECS
    }

    return context_from_deps(
        Deps.plain({MongoClientDepKey: mongo_client}).merge(
            Deps.routed({DocumentQueryDepKey: routes, DocumentCommandDepKey: routes})
        )
    )


async def test_the_challenge_store(mongo_client: MongoClient) -> None:
    await run_challenge_store_scenario(_context(mongo_client))


async def test_one_totp_code_verified_twice_at_once_passes_once(mongo_client: MongoClient) -> None:
    await run_totp_concurrency_scenario(_context(mongo_client))


async def test_recovery_codes_under_concurrency(mongo_client: MongoClient) -> None:
    await run_recovery_concurrency_scenario(_context(mongo_client))


async def test_a_login_ticket_is_used_once_within_its_attempts(mongo_client: MongoClient) -> None:
    await run_mfa_ticket_concurrency_scenario(_context(mongo_client))
