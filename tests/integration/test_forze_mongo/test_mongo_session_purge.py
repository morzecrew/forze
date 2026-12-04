"""The session purge on Mongo.

The mock leg is ``tests/unit/test_forze_identity/authn/test_session_purge_step.py``.
"""

from __future__ import annotations

from uuid import uuid4

import pytest

from forze.application.contracts.document import DocumentCommandDepKey, DocumentQueryDepKey
from forze.application.execution import Deps
from forze_identity.authn.application.specs import session_spec
from forze_mongo.execution.deps import ConfigurableMongoDocument, MongoDocumentConfig
from forze_mongo.execution.deps.keys import MongoClientDepKey
from forze_mongo.kernel.client import MongoClient
from tests.support.execution_context import context_from_deps
from tests.support.session_purge_conformance import run_session_purge_scenario

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

# ----------------------- #


async def test_the_session_purge_keeps_a_rotated_row_for_its_retention(
    mongo_client: MongoClient,
) -> None:
    db, name = f"sessions_{uuid4().hex[:8]}", str(session_spec.name)
    routes = {
        name: ConfigurableMongoDocument(
            config=MongoDocumentConfig(read=(db, name), write=(db, name)),
        )
    }
    ctx = context_from_deps(
        Deps.plain({MongoClientDepKey: mongo_client}).merge(
            Deps.routed({DocumentQueryDepKey: routes, DocumentCommandDepKey: routes})
        )
    )

    await run_session_purge_scenario(ctx)
