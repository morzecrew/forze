"""Whether row-level security is active on a table, for the connecting role."""

import weakref
from typing import Any, final

import attrs
from psycopg import sql

from forze.base.exceptions import exc

from ..client import PostgresClient, PostgresClientPort

# ----------------------- #

RLS_INACTIVE_CODE = "postgres_rls_inactive"

_CHECK = sql.SQL(
    """
    SELECT c.relkind,
           c.relrowsecurity,
           c.relforcerowsecurity,
           pg_has_role(current_user, c.relowner, 'USAGE') AS owns,
           EXISTS (SELECT 1 FROM pg_policy p WHERE p.polrelid = c.oid) AS has_policy,
           r.rolsuper,
           r.rolbypassrls
    FROM pg_class c
    JOIN pg_namespace n ON n.oid = c.relnamespace
    JOIN pg_roles r ON r.rolname = current_user
    WHERE n.nspname = %(schema)s AND c.relname = %(name)s
    """
)

# ....................... #


def _rls_inactive_rule(row: dict[str, Any] | None) -> str | None:
    """Why RLS is not active on the table *row* describes, or ``None`` when it is."""

    if row is None:
        return "it does not exist"

    if row["relkind"] not in ("r", "p"):
        return "it is not a table, and a view is not supported on a route with row level security"

    if not row["relrowsecurity"]:
        return "row level security is not enabled"

    if row["rolsuper"] or row["rolbypassrls"]:
        return "the connecting role bypasses row level security"

    if row["owns"] and not row["relforcerowsecurity"]:
        return "the connecting role owns it and row level security is not forced"

    if not row["has_policy"]:
        return "it has no policy"

    return None


# ....................... #


@final
@attrs.define(slots=True)
class PostgresRlsCheck:
    """Prove row-level security is active on each table a route resolves to, once per process.

    Active means: the relation is a table, RLS is enabled, ``FORCE`` is set when the
    connecting role owns it, at least one policy exists, and the role is neither superuser
    nor ``BYPASSRLS``. Policy content is not read: this proves the mechanism is on, not that
    the policies isolate anything. A result is kept for as long as the client that proved it
    lives with the pool it proved it on: a routed tenant's client rebuilt after a credential
    change, perhaps for another database, is checked again, and so is a client closed and
    initialized again. A client the pool drops takes its results with it.
    """

    _passed: dict[int, tuple[weakref.ref[PostgresClientPort], int, set[tuple[str, str]]]] = (
        attrs.field(factory=dict, init=False)
    )

    # ....................... #

    async def ensure(
        self,
        client: PostgresClientPort,
        schema: str,
        name: str,
    ) -> None:
        """Refuse unless RLS is active on ``schema.name`` for the role *client* connects as.

        *client* is the one that reaches the database, not a routing facade: the same table
        name in two databases is two tables.

        :raises CoreException: ``configuration``, code ``postgres_rls_inactive``.
        """

        opened = client.open_count() if isinstance(client, PostgresClient) else 0
        entry = self._passed.get(id(client))

        # An id is reused only once its object is gone, which removed the entry first.
        if entry is not None and entry[1] == opened and (schema, name) in entry[2]:
            return

        row = await client.fetch_one(_CHECK, {"schema": schema, "name": name})

        if (rule := _rls_inactive_rule(row)) is not None:
            raise exc.configuration(
                f"Row level security is not active on {schema}.{name}: {rule}.",
                code=RLS_INACTIVE_CODE,
            )

        if entry is None or entry[1] != opened:
            key = id(client)
            entry = (weakref.ref(client, lambda _gone: self._passed.pop(key, None)), opened, set())
            self._passed[key] = entry

        entry[2].add((schema, name))
