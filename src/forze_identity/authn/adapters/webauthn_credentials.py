"""Passkey management, and the credential reads the ceremonies share. No fido2 here."""

from collections.abc import Sequence
from typing import Any, Final, final
from uuid import UUID

import attrs

from forze.application.contracts.authn import (
    AuthnEventEmitter,
    AuthnEventKind,
    AuthnIdentity,
    WebAuthnCredentialInfo,
    WebAuthnCredentialLifecyclePort,
    credential_digest,
)
from forze.application.contracts.document import DocumentCommandPort, DocumentQueryPort
from forze.base.exceptions import CoreException, exc
from forze_identity._secure_spec import forbid_cache_and_history

from ..domain.models.webauthn import (
    CreateWebAuthnCredentialCmd,
    ReadWebAuthnCredential,
    UpdateWebAuthnCredentialCmd,
    WebAuthnCredential,
)
from ._utils import STALE_RETRIES, lost_write_race

# ----------------------- #

WebAuthnCommands = DocumentCommandPort[
    ReadWebAuthnCredential,
    WebAuthnCredential,
    CreateWebAuthnCredentialCmd,
    UpdateWebAuthnCredentialCmd,
]

_PAGE: Final = 200
"""Passkeys read per round trip."""

MAX_LABEL_LENGTH: Final = 256
"""The longest label a passkey may carry."""


def check_label(label: str | None) -> None:
    """Refuse a label longer than :data:`MAX_LABEL_LENGTH`."""

    if label is not None and len(label) > MAX_LABEL_LENGTH:
        raise exc.validation(
            f"A passkey label holds at most {MAX_LABEL_LENGTH} characters",
            code="webauthn_label_invalid",
        )


async def find_credential(
    qry: DocumentQueryPort[ReadWebAuthnCredential],
    credential_id: str,
) -> ReadWebAuthnCredential | None:
    """The passkey with *credential_id*, active or not."""

    return await qry.find(filters={"$values": {"credential_id": credential_id}})


async def principal_credentials(
    qry: DocumentQueryPort[ReadWebAuthnCredential],
    principal_id: UUID,
    *,
    active: bool = False,
) -> list[ReadWebAuthnCredential]:
    """The principal's passkeys, oldest first (ids are time-ordered); only the active ones with
    *active*.

    Read a page at a time, since revoked passkeys stay as rows and pile up past any page. Each
    page starts after the last id read, so a passkey revoked meanwhile shifts none.
    """

    values: dict[str, Any] = {"principal_id": principal_id}

    if active:
        values["is_active"] = True

    rows: list[ReadWebAuthnCredential] = []

    while True:
        if rows:
            values["id"] = {"$gt": rows[-1].id}

        filters: Any = {"$values": values}
        page = await qry.find_many(
            filters=filters,
            pagination={"limit": _PAGE},
            sorts={"id": "asc"},
        )
        rows.extend(page.hits)

        if len(page.hits) < _PAGE:
            return rows


def credential_info(row: ReadWebAuthnCredential) -> WebAuthnCredentialInfo:
    return WebAuthnCredentialInfo(
        credential_id=row.credential_id,
        label=row.label,
        created_at=row.created_at,
        last_used_at=row.last_used_at,
        backup_eligible=row.backup_eligible,
        backup_state=row.backup_state,
        transports=tuple(row.transports),
        is_active=row.is_active,
    )


def _not_found() -> CoreException:
    # A 404, not a 401: the caller is signed in. Another principal's passkey answers as a
    # missing one, disclosing nothing.
    return exc.not_found("Passkey not found", code="webauthn_credential_not_found")


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class WebAuthnCredentialLifecycleAdapter(WebAuthnCredentialLifecyclePort):
    """List, rename and revoke passkeys over the credential document.

    A revoked passkey stays as an inactive row, so its id can never be registered again. A write
    that a concurrent login made stale is read again and made again.
    """

    qry: DocumentQueryPort[ReadWebAuthnCredential]
    """Passkey query port."""

    cmd: WebAuthnCommands
    """Passkey command port."""

    events: AuthnEventEmitter | None = None
    """Emits ``FACTOR_REMOVED``; ``None`` disables emission."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        forbid_cache_and_history(self.qry.spec, self.cmd.spec, label="Passkey")

    # ....................... #

    async def list(self, identity: AuthnIdentity) -> Sequence[WebAuthnCredentialInfo]:
        return await self.list_principal(identity.principal_id)

    async def list_principal(self, principal_id: UUID) -> Sequence[WebAuthnCredentialInfo]:
        return [credential_info(row) for row in await principal_credentials(self.qry, principal_id)]

    # ....................... #

    async def _own(self, identity: AuthnIdentity, credential_id: str) -> ReadWebAuthnCredential:
        row = await find_credential(self.qry, credential_id)

        if row is None or row.principal_id != identity.principal_id:
            raise _not_found()

        return row

    async def _write(self, row: ReadWebAuthnCredential, dto: UpdateWebAuthnCredentialCmd) -> bool:
        """Write *dto* over the passkey, re-reading it after a stale write; ``False`` when the
        passkey is already inactive."""

        stale = 0

        while True:
            if dto.is_active is False and not row.is_active:
                return False

            try:
                await self.cmd.update(row.id, row.rev, dto, return_new=False, merge=False)
                return True

            except CoreException as error:
                if not lost_write_race(error) or stale == STALE_RETRIES:
                    raise

            stale += 1
            fresh = await find_credential(self.qry, row.credential_id)

            if fresh is None:
                raise _not_found()

            row = fresh

    # ....................... #

    async def rename(
        self,
        identity: AuthnIdentity,
        credential_id: str,
        label: str | None,
    ) -> None:
        check_label(label)
        await self._write(
            await self._own(identity, credential_id), UpdateWebAuthnCredentialCmd(label=label)
        )

    # ....................... #

    async def revoke(self, identity: AuthnIdentity, credential_id: str) -> None:
        await self._revoke(await self._own(identity, credential_id), revoked_by="owner")

    async def revoke_principal(self, credential_id: str) -> None:
        # The caller is an administrator its operation has authorized, so an unknown passkey
        # says so: a silent success would leave a mistyped id looking revoked.
        row = await find_credential(self.qry, credential_id)

        if row is None:
            raise _not_found()

        await self._revoke(row, revoked_by="admin")

    async def _revoke(self, row: ReadWebAuthnCredential, *, revoked_by: str) -> None:
        if not await self._write(row, UpdateWebAuthnCredentialCmd(is_active=False)):
            return

        if self.events is not None:
            await self.events.emit(
                AuthnEventKind.FACTOR_REMOVED,
                principal_id=row.principal_id,
                details={
                    "factor": "webauthn",
                    "credential": credential_digest(row.credential_id),
                    "revoked_by": revoked_by,
                },
            )
