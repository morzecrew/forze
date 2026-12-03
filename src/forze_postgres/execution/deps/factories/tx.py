"""Postgres transaction manager dep factory."""

from functools import partial
from typing import TYPE_CHECKING

from ....adapters import PostgresTxManagerAdapter
from ..keys import PostgresClientDepKey, PostgresSessionSettingsDepKey

if TYPE_CHECKING:
    from forze.application.contracts.transaction import TransactionManagerPort
    from forze.application.execution.context import ExecutionContext

# ----------------------- #


def postgres_txmanager(context: "ExecutionContext") -> "TransactionManagerPort":
    """Build a Postgres-backed transaction manager for the execution context.

    :param context: Execution context for resolving the Postgres client.
    :returns: Tx manager port backed by :class:`PostgresTxManagerAdapter`.
    """

    client = context.deps.provide(PostgresClientDepKey)

    if not context.deps.exists(PostgresSessionSettingsDepKey):
        return PostgresTxManagerAdapter(client=client)

    settings = context.deps.provide(PostgresSessionSettingsDepKey)

    return PostgresTxManagerAdapter(
        client=client, session_values=partial(settings.resolve_available, context)
    )
