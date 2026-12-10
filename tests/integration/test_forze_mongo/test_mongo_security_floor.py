"""The Mongo leg of the security floor battery: the records round-trip, a second first write
collides on the record's id, and of two writers that read one revision exactly one wins."""

from __future__ import annotations

from uuid import uuid4

import pytest

pytest.importorskip("pymongo")

from forze.application.contracts.crypto import security_floor_spec
from forze.application.contracts.document import DocumentCommandDepKey, DocumentQueryDepKey
from forze.application.execution import Deps
from forze_mongo.execution.deps.configs import MongoDocumentConfig
from forze_mongo.execution.deps.factories import ConfigurableMongoDocument
from forze_mongo.execution.deps.keys import MongoClientDepKey
from forze_mongo.kernel.client import MongoClient
from tests.support.execution_context import context_from_deps
from tests.support.security_floor_conformance import SECURITY_FLOOR_BATTERY, Check, audit_deps

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


@pytest.mark.parametrize("check", SECURITY_FLOOR_BATTERY, ids=lambda check: check.__name__)
async def test_the_battery(check: Check, mongo_client: MongoClient) -> None:
    db = (await mongo_client.db()).name
    collection = f"security_floor_{uuid4().hex[:8]}"
    document = ConfigurableMongoDocument(
        config=MongoDocumentConfig(read=(db, collection), write=(db, collection))
    )
    name = str(security_floor_spec().name)
    ctx = context_from_deps(
        Deps.merge(
            Deps.plain({MongoClientDepKey: mongo_client}),
            Deps.routed(
                {DocumentQueryDepKey: {name: document}, DocumentCommandDepKey: {name: document}}
            ),
        ),
        audit_deps(),
    )

    await check(ctx)
