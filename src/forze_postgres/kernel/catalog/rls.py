"""Whether row-level security is active on a table, for the connecting role."""

from typing import Any, final

import attrs
from psycopg import sql

from forze.base.exceptions import exc

from ..client import PostgresClientPort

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
    the policies isolate anything. A result is kept until the process restarts.
    """

    _passed: set[tuple[str | None, str, str]] = attrs.field(factory=set, init=False)

    # ....................... #

    async def ensure(
        self,
        client: PostgresClientPort,
        schema: str,
        name: str,
        *,
        partition: str | None = None,
    ) -> None:
        """Refuse unless RLS is active on ``schema.name`` for the role *client* connects as.

        :param partition: Which database the client reaches, when it routes per tenant: the
            same table name in two databases is two tables.
        :raises CoreException: ``configuration``, code ``postgres_rls_inactive``.
        """

        key = (partition, schema, name)

        if key in self._passed:
            return

        row = await client.fetch_one(_CHECK, {"schema": schema, "name": name})

        if (rule := _rls_inactive_rule(row)) is not None:
            raise exc.configuration(
                f"Row level security is not active on {schema}.{name}: {rule}.",
                code=RLS_INACTIVE_CODE,
            )

        self._passed.add(key)
