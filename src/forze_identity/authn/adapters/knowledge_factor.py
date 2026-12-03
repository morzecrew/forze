"""The knowledge factor: the default over password accounts, and how a check's outcome counts."""

from collections.abc import Awaitable, Callable, Sequence
from typing import Final, final
from uuid import UUID

import attrs

from forze.application.contracts.authn import KnowledgeFactorPort
from forze.application.contracts.document import DocumentQueryPort
from forze.base.exceptions import CoreException, ExceptionKind
from forze_identity._secure_spec import forbid_cache_and_history

from ..domain.models.account import ReadPasswordAccount
from ..services import PasswordService
from ._utils import find_password_account_by_principal_id

# ----------------------- #

_OUTAGES: Final = frozenset({ExceptionKind.INFRASTRUCTURE, ExceptionKind.TIMEOUT})
"""Kinds a check's failure propagates with uncounted, so an outage of the store never locks
users out."""


async def verify_knowledge(
    knowledge: KnowledgeFactorPort,
    principal_id: UUID,
    secret: str,
    *,
    count: Callable[[], Awaitable[None]],
) -> bool:
    """Check *secret* with *knowledge* and classify what it answers.

    :param count: Counts a failed check on every key and emits ``LOGIN_FAILED``; called before
        an unclassified error propagates.
    :returns: Whether the check passed; ``False`` also for an ``authentication`` error.
    :raises CoreException: ``infrastructure`` or ``timeout`` from the check, uncounted.
    :raises Exception: Any other error from the check, unchanged, once *count* has run: an
        adapter that lets a wrong secret escape as an exception is still throttled.
    """

    try:
        return await knowledge.verify(principal_id, secret)

    except CoreException as error:
        if error.kind is ExceptionKind.AUTHENTICATION:
            return False

        if error.kind not in _OUTAGES:
            await count()

        raise

    except Exception:
        await count()
        raise


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class PasswordAccountKnowledgeFactor(KnowledgeFactorPort):
    """The principal's active password account: its hash is the secret, and its username and
    email the logins the secret opens.

    A principal without an active account is not enrolled, opens no login, and is checked
    against the timing dummy hash, as an unknown login is, and refused.
    """

    password_svc: PasswordService
    """Password hashing."""

    pa_qry: DocumentQueryPort[ReadPasswordAccount]
    """Password accounts."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        forbid_cache_and_history(self.pa_qry.spec, label="Password account")

    async def _active(self, principal_id: UUID) -> ReadPasswordAccount | None:
        account = await find_password_account_by_principal_id(self.pa_qry, principal_id)

        return account if account is not None and account.is_active else None

    # ....................... #

    async def enrolled(self, principal_id: UUID) -> bool:
        return await self._active(principal_id) is not None

    async def logins(self, principal_id: UUID) -> Sequence[str]:
        account = await self._active(principal_id)

        if account is None:
            return ()

        return tuple(login for login in (account.username, account.email) if login)

    async def verify(self, principal_id: UUID, secret: str) -> bool:
        account = await self._active(principal_id)
        password_hash = (
            account.password_hash
            if account is not None
            else await self.password_svc.timing_dummy_hash()
        )
        verified = await self.password_svc.verify_password(
            password_hash=password_hash, password=secret
        )

        return verified and account is not None
