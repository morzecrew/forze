from collections.abc import Awaitable, Callable, Sequence
from typing import Any, final
from uuid import UUID

import attrs

from forze.application.contracts.document import (
    DocumentCommandPort,
    DocumentQueryPort,
    KeyedUpdate,
)
from forze.base.exceptions import CoreException, exc
from forze_identity._transaction import enlisted

from ..domain.models.account import (
    ApiKeyAccount,
    CreateApiKeyAccountCmd,
    PasswordAccount,
    ReadApiKeyAccount,
    ReadPasswordAccount,
    UpdateApiKeyAccountCmd,
    UpdatePasswordAccountCmd,
)
from ..domain.models.factors import (
    CreateTotpCredentialCmd,
    ReadTotpCredential,
    TotpCredential,
    UpdateTotpCredentialCmd,
)
from ..domain.models.webauthn import (
    CreateWebAuthnCredentialCmd,
    ReadWebAuthnCredential,
    UpdateWebAuthnCredentialCmd,
    WebAuthnCredential,
)
from ..services import ApiKeyRevocation
from ._utils import STALE_RETRIES, detected_stale, find_password_account_by_principal_id

# ----------------------- #

_DEACTIVATE_BATCH = 1_000
"""API keys or passkeys deactivated per round trip, below every store's implicit read limit."""

# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class AuthnCredentialDeactivationHelper:
    """Deactivate password, API key, TOTP and passkey credential rows for a principal.

    Each store is optional: a deployment that never wired password or API-key authn has no
    route for that store, and its leg is skipped. Pass both ports of a store or neither.

    A write a concurrent password change or key rotation made stale is read again and closed
    again, a few times in a row at most, so a deactivation does not leave a credential open for
    losing one write. A conflict the backend reports has aborted the transaction and propagates.
    """

    pa_qry: DocumentQueryPort[ReadPasswordAccount] | None = None
    pa_cmd: (
        DocumentCommandPort[
            ReadPasswordAccount,
            PasswordAccount,
            Any,
            UpdatePasswordAccountCmd,
        ]
        | None
    ) = None
    ak_qry: DocumentQueryPort[ReadApiKeyAccount] | None = None
    ak_cmd: (
        DocumentCommandPort[
            ReadApiKeyAccount,
            ApiKeyAccount,
            CreateApiKeyAccountCmd,
            UpdateApiKeyAccountCmd,
        ]
        | None
    ) = None

    totp_qry: DocumentQueryPort[ReadTotpCredential] | None = None
    totp_cmd: (
        DocumentCommandPort[
            ReadTotpCredential,
            TotpCredential,
            CreateTotpCredentialCmd,
            UpdateTotpCredentialCmd,
        ]
        | None
    ) = None

    wa_qry: DocumentQueryPort[ReadWebAuthnCredential] | None = None
    wa_cmd: (
        DocumentCommandPort[
            ReadWebAuthnCredential,
            WebAuthnCredential,
            CreateWebAuthnCredentialCmd,
            UpdateWebAuthnCredentialCmd,
        ]
        | None
    ) = None

    key_revocation: ApiKeyRevocation | None = None
    """When set, every key of the principal, deactivated now or before, has ``revoked`` written
    to the revocation states once the deactivation commits."""

    principals: DocumentQueryPort[Any] | None = None
    """The policy principals, on Postgres: when the open transaction holds their reads, the
    principal's row is read ``for_update`` after its password account and before its other
    credentials. An API-key issue and a passkey registration lock that row before they write,
    so one that took it first has committed before the API keys and passkeys are read here, and
    one that comes later finds the principal deactivated, at read committed (above it, the reads
    here see the snapshot taken before the lock's wait). ``None`` where no creation locks a
    principal (``eligibility="allow_all"``), and on a backend whose locking read excludes nothing
    (Mongo, the mock): there a credential created during the deactivation can stay active."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        # Half a store would skip its leg silently, leaving credentials active.
        if (
            (self.pa_qry is None) != (self.pa_cmd is None)
            or (self.ak_qry is None) != (self.ak_cmd is None)
            or (self.totp_qry is None) != (self.totp_cmd is None)
            or (self.wa_qry is None) != (self.wa_cmd is None)
        ):
            raise exc.configuration(
                "AuthnCredentialDeactivationHelper takes both ports of a credential store or "
                "neither."
            )

    # ....................... #

    async def deactivate_all(self, principal_id: UUID) -> None:
        await self._deactivate_password_account(principal_id)

        if self.principals is not None and enlisted(self.principals):
            # After the account, the order a password change takes the two in, and before the
            # keys, the order an issue an API key authenticated takes the two in (principals).
            await self.principals.find(filters={"$values": {"id": principal_id}}, for_update=True)

        await self._deactivate_api_keys(principal_id)
        await self._deactivate_totp(principal_id)

        if self.wa_qry is not None and self.wa_cmd is not None:
            await _deactivate_paged(
                self.wa_qry,
                self.wa_cmd,
                principal_id,
                UpdateWebAuthnCredentialCmd(is_active=False),
            )

    # ....................... #

    async def _deactivate_totp(self, principal_id: UUID) -> None:
        if self.totp_qry is None or self.totp_cmd is None:
            return

        for attempt in range(STALE_RETRIES + 1):
            credential = await self.totp_qry.find(
                filters={"$values": {"principal_id": principal_id}}
            )

            if credential is None or not credential.is_active:
                return

            try:
                # A concurrent code check moves the revision; the credential is read again.
                await self.totp_cmd.update(
                    credential.id,
                    credential.rev,
                    UpdateTotpCredentialCmd(is_active=False),
                    return_new=False,
                )
                return

            except CoreException as error:
                if not detected_stale(error) or attempt == STALE_RETRIES:
                    raise

    # ....................... #

    async def _deactivate_password_account(self, principal_id: UUID) -> None:
        if self.pa_qry is None or self.pa_cmd is None:
            return

        for attempt in range(STALE_RETRIES + 1):
            account = await find_password_account_by_principal_id(
                self.pa_qry,
                principal_id,
                lock=True,
            )

            if account is None or not account.is_active:
                return

            try:
                await self.pa_cmd.update(
                    account.id,
                    account.rev,
                    UpdatePasswordAccountCmd(is_active=False),
                    return_new=False,
                )
                return

            except CoreException as error:
                if not detected_stale(error) or attempt == STALE_RETRIES:
                    raise

    # ....................... #

    async def _deactivate_api_keys(self, principal_id: UUID) -> None:
        if self.ak_qry is None or self.ak_cmd is None:
            return

        # Every key, active or not: a retry then repairs a write-through that failed.
        revoke = self.key_revocation.revoke if self.key_revocation is not None else None

        await _deactivate_paged(
            self.ak_qry,
            self.ak_cmd,
            principal_id,
            UpdateApiKeyAccountCmd(is_active=False),
            after_page=revoke,
        )


# ....................... #


async def _deactivate_paged[R: ReadApiKeyAccount | ReadWebAuthnCredential](
    qry: DocumentQueryPort[R],
    cmd: DocumentCommandPort[R, Any, Any, Any],
    principal_id: UUID,
    dto: UpdateApiKeyAccountCmd | UpdateWebAuthnCredentialCmd,
    *,
    after_page: Callable[[Sequence[R]], Awaitable[None]] | None = None,
) -> None:
    """Write *dto* over every active row of the principal, a page at a time.

    A page a concurrent write made stale is read again, a few times in a row at most.
    *after_page* sees every row of each page, active or not, once its writes landed.
    """

    offset = 0
    stale = 0

    # A read naming no limit stops at the store's implicit cap; page through every row.
    # ponytail: offset pages; keyset by id if principals ever hold many thousands of rows.
    while True:
        page = await qry.find_many(
            filters={"$values": {"principal_id": principal_id}},
            pagination={"limit": _DEACTIVATE_BATCH, "offset": offset},
            sorts={"id": "asc"},
        )
        upds = [KeyedUpdate(id=row.id, rev=row.rev, dto=dto) for row in page.hits if row.is_active]

        if upds:
            try:
                await cmd.update_many(upds, return_new=False)

            except CoreException as error:
                if not detected_stale(error) or stale >= STALE_RETRIES:
                    raise

                # The page is read again, with the row a concurrent write left.
                stale += 1
                continue

        stale = 0

        if after_page is not None:
            await after_page(page.hits)

        # A deactivated row stays under the filter, so the next page starts past this one.
        if len(page.hits) < _DEACTIVATE_BATCH:
            return

        offset += len(page.hits)
