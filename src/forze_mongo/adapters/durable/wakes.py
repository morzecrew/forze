"""Hear durable runs waiting to be claimed, through a Mongo change stream."""

from __future__ import annotations

from forze_mongo._compat import require_mongo

require_mongo()

# ....................... #

import asyncio
from typing import Any, Final, final

import attrs

from forze.application.contracts.durable.function import DurableRunWake
from forze_mongo.adapters._logger import logger
from forze_mongo.adapters.durable.run_store import UNANNOUNCED_FIELD
from forze_mongo.execution.deps.configs import MongoDurableRunConfig
from forze_mongo.kernel.client import MongoClient
from forze_mongo.kernel.relation import resolve_mongo_collection

# ----------------------- #

_PENDING: Final[str] = "pending"

_WAITING: Final[list[dict[str, Any]]] = [
    {
        "$match": {
            "$or": [
                # A run recorded, unless its submitter asked for no wake (``wake=False``).
                {
                    "operationType": "insert",
                    "fullDocument.status": _PENDING,
                    f"fullDocument.{UNANNOUNCED_FIELD}": {"$exists": False},
                },
                # A run back to pending (a retry, a requeue), or a waiting run's due time
                # moved by a joining submit, unless that submit asked for no wake. A
                # claim, a renewal or a landing sets neither field.
                {
                    "operationType": "update",
                    f"updateDescription.updatedFields.{UNANNOUNCED_FIELD}": {"$exists": False},
                    "$or": [
                        {"updateDescription.updatedFields.status": _PENDING},
                        {"updateDescription.updatedFields.available_at": {"$exists": True}},
                    ],
                },
            ]
        }
    },
    # The function's name is all a loop needs; the rest of the run stays on the server.
    {"$project": {"fullDocument.name": 1}},
]
"""The change-stream pipeline: the events after which a run may be claimable, or due sooner."""


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class MongoDurableRunWakes:
    """Hear the runs :class:`~forze_mongo.adapters.durable.MongoDurableRunStore` writes to
    its collection, from every process, through a change stream on it.

    Change streams need a replica set or a sharded cluster. On a standalone server
    :meth:`listen` says so once and waits, so the recovery loop keeps sweeping on its
    interval. It watches the collection the store resolves with no tenant bound, so a
    per-tenant collection resolver is not watched.
    """

    client: MongoClient
    """The client the run store writes through."""

    config: MongoDurableRunConfig
    """The run store's configuration, naming its collection."""

    # ....................... #

    async def listen(self, wake: DurableRunWake) -> None:
        """Call *wake* with the function name of each run waiting to be claimed, until
        cancelled, after a ``wake(None)`` once the stream is open; raise when it fails."""

        db_name, coll_name = await resolve_mongo_collection(self.config.collection, None)
        db = await self.client.db(db_name)

        if not _streams_supported(await db.command("hello")):
            logger.info(
                "Mongo has no change streams on a standalone server; durable recovery "
                "sweeps on its interval",
                collection=coll_name,
            )
            await asyncio.Event().wait()

        coll = db.get_collection(coll_name)

        # ``updateLookup`` names the run an update changed; an insert carries it already.
        async with await coll.watch(_WAITING, full_document="updateLookup") as stream:
            logger.info("Listening for durable runs", collection=coll_name)
            # Whatever was written before the stream opened was announced to nobody.
            wake(None)

            async for change in stream:
                document = change.get("fullDocument") or {}
                wake(document.get("name"))


# ....................... #


def _streams_supported(hello: dict[str, Any]) -> bool:
    """Whether the server ``hello`` describes can serve change streams: a replica-set
    member or a sharded cluster's router."""

    return "setName" in hello or hello.get("msg") == "isdbgrid"
