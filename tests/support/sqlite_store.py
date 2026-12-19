"""A sealed SQLite store on a directory, over a keyring on ``LockableKeyManagement``, for the
documents, counters and transaction legs."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

import attrs

from forze.application.contracts.crypto import KeyRef, StaticKeyDirectory
from forze.application.execution import CryptoDepsModule, Deps, ExecutionContext
from forze.testing import context_from_deps
from forze_kms.local import LockableKeyManagement
from forze_sqlite import SqliteClient, SqliteDepsModule

# ----------------------- #

MASTER = {"k1": bytes(range(32))}
"""The master key the stores in these tests are sealed under."""

OTHER_MASTER = {"k1": bytes(range(1, 33))}
"""Another key under the same id: a key file recreated by mistake."""

TX = "sqlite"
"""The transaction route the legs open their scopes on."""


@attrs.define(slots=True, kw_only=True)
class SqliteStoreHarness:
    """One process's view of a store: its client, keys and context."""

    client: SqliteClient
    kms: LockableKeyManagement
    ctx: ExecutionContext

    async def close(self) -> None:
        await self.client.close()


def sqlite_store(
    directory: Path,
    *,
    documents: Iterable[str] = (),
    counters: Iterable[str] = (),
    tx: Iterable[str] = (TX,),
    store: str = "state",
    master: Mapping[str, bytes] | None = MASTER,
    extra: Deps | None = None,
    crypto: Mapping[str, Any] | None = None,
) -> SqliteStoreHarness:
    """A store under *directory* serving *documents*, *counters* and *tx* routes, plus *extra*
    deps (a read cache, say), its keyring built with *crypto*'s further ``CryptoDepsModule``
    options. With *master* ``None`` the keys stay locked until the test unlocks them."""

    client = SqliteClient(directory=directory)
    kms = LockableKeyManagement()

    if master is not None:
        kms.unlock(dict(master))

    module_kwargs: dict[str, object] = {
        "client": client,
        "store": store,
        "documents": frozenset(documents),
        "tx": frozenset(tx),
    }
    counter_routes = frozenset(counters)

    if counter_routes:
        module_kwargs["counters"] = counter_routes

    ctx = context_from_deps(
        CryptoDepsModule(
            kms=kms, directory=StaticKeyDirectory(KeyRef(key_id="k1")), **(crypto or {})
        )(),
        SqliteDepsModule(**module_kwargs)(),  # type: ignore[arg-type]
        *([extra] if extra is not None else []),
    )

    return SqliteStoreHarness(client=client, kms=kms, ctx=ctx)
