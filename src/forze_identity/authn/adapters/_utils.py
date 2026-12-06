from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any
from uuid import UUID

from forze.application.contracts.authn import AuthnIdentity
from forze.application.contracts.document import (
    DocumentCommandPort,
    DocumentQueryPort,
    KeyedUpdate,
)
from forze.base.exceptions import CoreException, ExceptionKind, exc
from forze.base.primitives import utcnow
from forze.domain.models import ReadDocument
from forze_identity._transaction import enlisted

from ..domain.models.account import ReadApiKeyAccount, ReadPasswordAccount
from ..domain.models.invite import ReadPasswordInvite
from ..domain.models.reset import ReadPasswordReset
from ..domain.models.session import (
    CreateSessionCmd,
    ReadSession,
    Session,
    UpdateSessionCmd,
)
from ..services._hmac_token import match_digests

# ----------------------- #


async def find_password_account_by_login(
    qry: DocumentQueryPort[ReadPasswordAccount],
    login: str,
) -> ReadPasswordAccount | None:
    page = await qry.find_many(
        filters={
            "$or": [
                {"$values": {"username": login}},
                {"$values": {"email": login}},
            ]
        },
        pagination={"limit": 2},
    )

    if not page.hits:
        return None

    if len(page.hits) > 1:
        raise exc.internal(
            "Multiple password accounts match this login",
            code="password_account_ambiguous",
        )

    return page.hits[0]


# ....................... #


async def find_password_account_by_principal_id(
    qry: DocumentQueryPort[ReadPasswordAccount],
    principal_id: UUID,
    *,
    lock: bool = False,
) -> ReadPasswordAccount | None:
    """The principal's password account.

    :param lock: Read it row-locked when the open transaction holds the store, as a password
        change, a reset and a deactivation do right before they write it: a concurrent one then
        waits and reads the account as this one left it, instead of failing on its revision. A
        store that cannot report its enlistment is read without the lock.
    """

    return await qry.find(
        filters={
            "$values": {
                "principal_id": principal_id,
            },
        },
        for_update=lock and enlisted(qry),
    )


# ....................... #


async def find_password_account_by_authn_identity(
    qry: DocumentQueryPort[ReadPasswordAccount],
    identity: AuthnIdentity,
) -> ReadPasswordAccount | None:
    return await find_password_account_by_principal_id(qry, identity.principal_id)


# ....................... #


async def find_api_key_account_by_key_hash(
    qry: DocumentQueryPort[ReadApiKeyAccount],
    key_hashes: Sequence[str],
) -> ReadApiKeyAccount | None:
    """The key stored under one of *key_hashes*, the presented key's candidate digests."""

    return await qry.find(
        filters={
            "$values": {
                "key_hash": match_digests(key_hashes),
            },
        }
    )


# ....................... #


async def find_api_key_account_by_id(
    qry: DocumentQueryPort[ReadApiKeyAccount],
    key_id: UUID,
) -> ReadApiKeyAccount | None:
    return await qry.find(
        filters={
            "$values": {
                "id": key_id,
            },
        }
    )


# ....................... #

_PAGE = 200
"""Rows read per round trip by :func:`find_every_page`."""


async def find_every_page[R: ReadDocument](
    qry: DocumentQueryPort[R],
    values: Mapping[str, Any],
) -> list[R]:
    """Every row matching *values*, oldest first (ids are time-ordered), a page at a time.

    Inactive rows stay and pile up past any page, so no cap holds. Each page starts after the
    last id read, so a row changed meanwhile shifts none.
    """

    rows: list[R] = []
    page_values = dict(values)

    while True:
        if rows:
            page_values["id"] = {"$gt": rows[-1].id}

        filters: Any = {"$values": page_values}
        page = await qry.find_many(
            filters=filters, pagination={"limit": _PAGE}, sorts={"id": "asc"}
        )
        rows.extend(page.hits)

        if len(page.hits) < _PAGE:
            return rows


async def find_api_key_accounts_by_principal(
    qry: DocumentQueryPort[ReadApiKeyAccount],
    principal_id: UUID,
) -> list[ReadApiKeyAccount]:
    """The principal's API keys, revoked and rotated ones included, oldest first."""

    return await find_every_page(qry, {"principal_id": principal_id})


# ....................... #


_REVOKE_BATCH = 1_000
"""Sessions revoked per round trip."""

STALE_RETRIES = 3
"""Consecutive writes a concurrent write may make stale before a revocation or a deactivation
gives up."""


def lost_write_race(error: CoreException) -> bool:
    """Whether a revision-checked write failed because another writer moved or removed the row
    first: a stale revision the store detected (:func:`detected_stale`) or a row gone.

    A conflict the backend reports, such as a serialization failure or a deadlock, is not one:
    it aborted the transaction, so it propagates.
    """

    return error.kind is ExceptionKind.NOT_FOUND or detected_stale(error)


def detected_stale(error: CoreException) -> bool:
    """Whether *error* is a stale batch the store detected itself, its transaction usable.

    Stale shows up as a revision mismatch when the read for the write sees the new revision,
    and as a conditional update that matched no row when it does not. Either is raised by
    the store with no driver error behind it. A conflict the backend reports arrives
    translated from a driver error, and the backend has aborted the transaction with it.
    """

    if error.code != "revision_mismatch" and error.kind is not ExceptionKind.CONCURRENCY:
        return False

    seen: set[int] = set()
    current = error.__cause__ or error.__context__

    while current is not None and id(current) not in seen:
        if not isinstance(current, CoreException):
            return False

        seen.add(id(current))
        current = current.__cause__ or current.__context__

    return True


# ....................... #


async def revoke_sessions_matching(
    session_qry: DocumentQueryPort[ReadSession],
    session_cmd: DocumentCommandPort[
        ReadSession,
        Session,
        CreateSessionCmd,
        UpdateSessionCmd,
    ],
    values: Mapping[str, Any],
    *,
    collect: bool = False,
) -> list[ReadSession]:
    """Revoke (set ``revoked_at``) every live session matching the ``$values`` filter.

    Shared by cascaded principal deactivation (token lifecycle) and the
    password-change "log out everywhere" cascade. Only live sessions match: a revoked
    or rotated one is already refused. Nothing revokes a session when it expires, so a
    principal can hold any number of them, and they are revoked in batches until a batch
    comes back short; each batch's revocations drop those rows out of the filter.

    A concurrent refresh can rotate a session between the read and the write, which makes
    its revision stale and refuses the batch. The batch is then read again, so the rotated
    session drops out and the session that replaced it is revoked instead; a batch that
    goes stale more than a few times in a row raises. A conflict the backend itself reports
    (a deadlock, a Mongo write conflict) has aborted the transaction, so it propagates for
    the transaction's owner to retry in a fresh one.

    :param collect: Return the revoked sessions; otherwise the list is empty, so a revocation
        of many sessions holds none of them.
    :returns: The sessions it revoked, as they were read, when *collect*.
    """

    filters: Any = {
        "$values": {
            **values,
            "revoked_at": None,
            "rotated_at": None,
        },
    }

    stale = 0
    revoked: list[ReadSession] = []

    while True:
        sessions = await session_qry.find_many(
            filters=filters,
            pagination={"limit": _REVOKE_BATCH},
        )

        if not sessions.hits:
            return revoked

        upds = [
            KeyedUpdate(id=x.id, rev=x.rev, dto=UpdateSessionCmd(revoked_at=utcnow()))
            for x in sessions.hits
        ]

        try:
            await session_cmd.update_many(upds, return_new=False)

        except CoreException as error:
            if not detected_stale(error) or stale >= STALE_RETRIES:
                raise

            stale += 1
            continue

        stale = 0

        if collect:
            revoked += sessions.hits

        if len(sessions.hits) < _REVOKE_BATCH:
            return revoked


# ....................... #


async def find_password_invite_by_digest(
    qry: DocumentQueryPort[ReadPasswordInvite],
    token_digests: Sequence[str],
) -> ReadPasswordInvite | None:
    """The invite stored under one of *token_digests*, the token's candidate digests."""

    return await qry.find(
        filters={
            "$values": {
                "token_digest": match_digests(token_digests),
            },
        }
    )


# ....................... #


async def find_password_reset_by_digest(
    qry: DocumentQueryPort[ReadPasswordReset],
    token_digests: Sequence[str],
) -> ReadPasswordReset | None:
    """The reset stored under one of *token_digests*, the token's candidate digests."""

    return await qry.find(
        filters={
            "$values": {
                "token_digest": match_digests(token_digests),
            },
        }
    )


# ....................... #


async def find_outstanding_password_resets(
    qry: DocumentQueryPort[ReadPasswordReset],
    principal_id: UUID,
) -> list[ReadPasswordReset]:
    """Find every still-unused reset for ``principal_id`` (for supersession)."""

    page = await qry.find_many(
        filters={
            "$values": {
                "principal_id": principal_id,
                "used_at": None,
            },
        }
    )

    return list(page.hits)


# ....................... #


async def purge_expired[R: ReadDocument](
    qry: DocumentQueryPort[R],
    cmd: DocumentCommandPort[R, Any, Any, Any],
    *,
    limit: int,
    before: datetime,
) -> int:
    """Delete up to *limit* rows whose ``expires_at`` is at or before *before*; how many were
    deleted.

    ``0`` when another purge deleted some of them first: they are left to it, so the tick ends.
    """

    page = await qry.find_many(
        filters={"$values": {"expires_at": {"$lte": before}}},
        pagination={"limit": limit},
        sorts={"expires_at": "asc"},
    )

    if page.hits:
        try:
            await cmd.kill_many([row.id for row in page.hits])

        except CoreException as error:
            # Another replica's purge deleted some of these first; the rest are left to it.
            if error.kind is not ExceptionKind.NOT_FOUND:
                raise

            return 0

    return len(page.hits)
