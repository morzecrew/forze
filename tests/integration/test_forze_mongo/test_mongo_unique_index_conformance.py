"""Mongo against the unique ``required_indexes`` battery.

Mongo creates no index from a spec, so the leg creates what a deployment would: a unique index
per unique entry, and for a ``skip_null`` one a ``partialFilterExpression`` on the field's
type, since a partial filter cannot say "not null".

The mock leg is ``tests/unit/test_forze_mock/test_mock_unique_index_conformance.py``.
"""

from __future__ import annotations

from uuid import uuid4

import pytest

from forze.application.contracts.document import DocumentCommandDepKey, DocumentQueryDepKey
from forze.application.execution import Deps
from forze_mongo.execution.deps import ConfigurableMongoDocument, MongoDocumentConfig
from forze_mongo.execution.deps.keys import MongoClientDepKey
from forze_mongo.kernel.client import MongoClient
from tests.support.execution_context import context_from_deps
from tests.support.unique_index_conformance import UNIQUE_INDEX_SPEC, assert_unique_indexes

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

# ----------------------- #


@pytest.mark.conformance(plane="unique_indexes", engine="mongo")
async def test_unique_index_battery(mongo_client: MongoClient) -> None:
    db_name = (await mongo_client.db()).name
    collection = f"unique_{uuid4().hex[:8]}"
    coll = await mongo_client.collection(collection, db_name=db_name)
    await coll.create_index("login", unique=True)
    await coll.create_index("code", unique=True)
    await coll.create_index(
        "tag", unique=True, partialFilterExpression={"tag": {"$type": "string"}}
    )

    configurable = ConfigurableMongoDocument(
        config=MongoDocumentConfig(read=(db_name, collection), write=(db_name, collection))
    )
    ctx = context_from_deps(
        Deps.plain(
            {
                MongoClientDepKey: mongo_client,
                DocumentQueryDepKey: configurable,
                DocumentCommandDepKey: configurable,
            }
        )
    )

    await assert_unique_indexes(
        ctx.document.command(UNIQUE_INDEX_SPEC),
        ctx.document.query(UNIQUE_INDEX_SPEC),
        update_matching=True,
    )
