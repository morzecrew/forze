from datetime import datetime, timedelta
from typing import final
from uuid import UUID

import attrs

from forze.application.contracts.authn import (
    AccessTokenCredentials,
    AuthnEventEmitter,
    AuthnEventKind,
    AuthnIdentity,
    CredentialLifetime,
    IssuedAccessToken,
    IssuedRefreshToken,
    IssuedTokens,
    PrincipalEligibilityPort,
    RefreshTokenCredentials,
    RefreshTokenReuseError,
    TokenLifecyclePort,
)
from forze.application.contracts.crypto import CryptoPolicy, SecurityFloorState
from forze.application.contracts.document import DocumentCommandPort, DocumentQueryPort
from forze.base.exceptions import CoreException, exc
from forze.base.primitives import utcnow, uuid4
from forze_identity._secure_spec import forbid_cache_and_history
from forze_identity._transaction import enlisted

from ..domain.constants import ACCESS_TOKEN_SCHEME
from ..domain.models.session import (
    CreateSessionCmd,
    ReadSession,
    Session,
    UpdateSessionCmd,
)
from ..services import (
    AccessTokenService,
    ApiKeyRevocation,
    RefreshTokenService,
    SessionRevocation,
)
from ._utils import detected_stale, revoke_sessions_matching

# ----------------------- #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class TokenLifecycleAdapter(TokenLifecyclePort):
    """Token lifecycle adapter.

    :meth:`reissue_tokens` rotates the caller's own session after a factor check: the session
    row is read under a lock in the transaction, a successor is created in its family and
    tenant, and the old row is marked rotated into it, as a refresh would.
    """

    access_svc: AccessTokenService
    """Access token service."""

    refresh_svc: RefreshTokenService
    """Refresh token service."""

    session_qry: DocumentQueryPort[ReadSession]
    """Session query port."""

    session_cmd: DocumentCommandPort[
        ReadSession,
        Session,
        CreateSessionCmd,
        UpdateSessionCmd,
    ]
    """Session command port."""

    eligibility: PrincipalEligibilityPort
    """Principal eligibility gate."""

    events: AuthnEventEmitter | None = None
    """Optional authn event emitter (best-effort; ``None`` disables emission).

    Emits ``TOKEN_REFRESHED`` on successful rotation, ``REFRESH_REUSE_DETECTED``
    when an already-rotated refresh token triggers family revocation,
    ``REFRESH_SUPERSEDED`` when one is refused within the reuse grace instead, and
    ``LOGOUT`` on :meth:`revoke_tokens`."""

    revocation: SessionRevocation | None = None
    """When set, tokens carry ``fam`` and ``pep``, every issue holds the principal's epoch, and
    every revocation writes its states through after commit."""

    key_revocation: ApiKeyRevocation | None = None
    """When set, a session issued from a request that authenticated with an API key re-reads
    that key's row first, so a key admitted from a stale cached state mints nothing."""

    policy: CryptoPolicy | None = None
    """Crypto policy whose ``verify`` suite set gates issuance, refresh and reissue before
    signing or rotating a session."""

    floor: SecurityFloorState | None = None
    """Security floor whose ``verify`` admissions gate issuance, refresh and reissue."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        qry_spec = self.session_qry.spec
        cmd_spec = self.session_cmd.spec

        forbid_cache_and_history(qry_spec, cmd_spec, label="Session")

    # ....................... #

    @property
    def access_expires_in(self) -> timedelta:
        return self.access_svc.config.expires_in

    @property
    def refresh_expires_in(self) -> timedelta:
        return self.refresh_svc.config.expires_in

    # ....................... #

    async def issue_tokens(
        self,
        identity: AuthnIdentity,
        *,
        tenant_id: UUID | None = None,
    ) -> IssuedTokens:
        # A token minted for a delegated identity would authenticate as the principal alone,
        # with no actor, and escape the delegation's intersection.
        if identity.actor is not None:
            raise exc.authorization(
                "A delegated caller cannot mint a session for the principal it acts for",
                code="delegate_denied",
            )

        # Locked until the session commits, so a concurrent deactivation cannot miss it.
        await self.eligibility.require_authentication_allowed(
            identity.principal_id,
            for_update=True,
        )

        if self.key_revocation is not None:
            # A session issued from a request an API key authenticated, for whomever, must not
            # outlive that key. Its row is taken after the principal's and before the epoch, the
            # order a deactivation takes them in.
            await self.key_revocation.recheck_caller()

        # Held until the session commits, so a concurrent logout revokes it or raises first.
        epoch = await self._hold_epoch(identity.principal_id)

        if self.revocation is not None:
            # A session issued from a token (a tenant switch) must not outlive that token.
            await self.revocation.recheck_caller(identity.principal_id, epoch=epoch)
        now = utcnow()

        refresh_expires_at = now + self.refresh_expires_in

        # Only a factor check sets the context; issuing carries the identity's as it is.
        refresh_token = self.refresh_svc.generate_token(identity.context)
        refresh_digest = self._bound_digest(refresh_token)

        family_id = uuid4()
        session_id = uuid4()
        session_cmd = CreateSessionCmd(
            principal_id=identity.principal_id,
            tenant_id=tenant_id,
            refresh_digest=refresh_digest,
            expires_at=refresh_expires_at,
            family_id=family_id,
        )

        # Issued before the row is stored: a refused suite leaves no session behind.
        access_token = await self.access_svc.issue_token(
            principal_id=identity.principal_id,
            tenant_id=tenant_id,
            session_id=session_id,
            family_id=family_id if epoch is not None else None,
            epoch=epoch,
            context=identity.context,
            policy=self.policy,
            floor=self.floor,
        )

        await self.session_cmd.create(session_cmd, id=session_id, return_new=False)

        return self._issued(access_token, refresh_token, now=now)

    # ....................... #

    def _issued(self, access_token: str, refresh_token: str, *, now: datetime) -> IssuedTokens:
        """The token pair minted at *now*, with both lifetimes."""

        return IssuedTokens(
            access=IssuedAccessToken(
                token=AccessTokenCredentials(token=access_token, scheme=ACCESS_TOKEN_SCHEME),
                lifetime=CredentialLifetime(
                    expires_in=self.access_expires_in,
                    issued_at=now,
                    expires_at=now + self.access_expires_in,
                ),
            ),
            refresh=IssuedRefreshToken(
                token=RefreshTokenCredentials(token=refresh_token),
                lifetime=CredentialLifetime(
                    expires_in=self.refresh_expires_in,
                    issued_at=now,
                    expires_at=now + self.refresh_expires_in,
                ),
            ),
        )

    # ....................... #

    async def _hold_epoch(self, principal_id: UUID) -> int | None:
        if self.revocation is None:
            return None

        return await self.revocation.hold_epoch(principal_id)

    # ....................... #

    async def revoke_tokens(self, identity: AuthnIdentity) -> None:
        # Before the scan: an issue that held the epoch first has committed its session.
        if self.revocation is not None:
            await self.revocation.raise_epoch(identity.principal_id)

        await revoke_sessions_matching(
            self.session_qry,
            self.session_cmd,
            {"principal_id": identity.principal_id},
        )

        if self.events is not None:
            await self.events.emit(
                AuthnEventKind.LOGOUT,
                principal_id=identity.principal_id,
            )

    # ....................... #

    async def revoke_tokens_by_refresh_token(self, refresh_token: RefreshTokenCredentials) -> None:
        session = await self._find_session(refresh_token)

        if (
            session is None
            or session.revoked_at is not None
            or session.rotated_at is not None
            or session.expires_at <= utcnow()
        ):
            return

        await self.revoke_tokens(AuthnIdentity(principal_id=session.principal_id))

    # ....................... #

    def _bound_digest(self, refresh_token: str) -> str:
        """The digest of *refresh_token* bound to the audience this lifecycle issues under."""

        return self.refresh_svc.calculate_bound_token_digest(
            refresh_token,
            self.access_svc.config.audience,
        )

    # ....................... #

    async def _find_session(self, refresh_token: RefreshTokenCredentials) -> ReadSession | None:
        """The session row *refresh_token* was issued for under this lifecycle's audience.

        A token issued under another audience finds none. A row stored before digests bound
        the audience is found by the unbound digest under any audience. Live and unexpired, it
        refreshes once into a bound successor. Rotated, it answers as any rotated row does,
        expired or not, for as long as the row is kept: a replay after the grace revokes the
        family under any audience, as it would under its own. Its digest is immutable, so the
        row cannot be rebound when it rotates. Each candidate digest is read in turn, under the
        active pepper first (:meth:`RefreshTokenService.candidate_session_digests`).
        """

        if not refresh_token.token:
            return None

        try:
            digests = self.refresh_svc.candidate_session_digests(
                refresh_token.token,
                self.access_svc.config.audience,
            )

        except ValueError:
            # Not a token this service minted (malformed, or a context segment respelled).
            return None

        for refresh_digest in digests:
            session = await self.session_qry.find(
                filters={
                    "$values": {
                        "refresh_digest": refresh_digest,
                    }
                }
            )

            if session is not None:
                return session

        return None

    # ....................... #

    async def revoke_chain_of_tokens(self, principal_id: UUID, family_id: UUID) -> None:
        if self.revocation is not None:
            self.revocation.require_transaction()

        revoked = await revoke_sessions_matching(
            self.session_qry,
            self.session_cmd,
            {
                "principal_id": principal_id,
                "family_id": family_id,
            },
            collect=self.revocation is not None,
        )

        if self.revocation is not None:
            await self.revocation.revoke(principal_id, sessions=revoked, families=[family_id])

    # ....................... #

    async def _within_reuse_grace(self, session: ReadSession) -> bool:
        """Whether rotated *session* was presented within the grace, its successor unused."""

        grace = self.refresh_svc.config.reuse_grace

        if (
            grace <= timedelta(0)
            or session.revoked_at is not None
            or session.rotated_at is None
            or session.replaced_by is None
            or utcnow() - session.rotated_at > grace
        ):
            return False

        successor = await self.session_qry.find(
            filters={"$values": {"id": session.replaced_by}},
        )

        return (
            successor is not None and successor.rotated_at is None and successor.revoked_at is None
        )

    # ....................... #

    async def _superseded(self, session: ReadSession) -> CoreException:
        """The refusal of an overlapping refresh, its event emitted (best-effort)."""

        if self.events is not None:
            await self.events.emit(
                AuthnEventKind.REFRESH_SUPERSEDED,
                principal_id=session.principal_id,
                tenant_id=session.tenant_id,
            )

        return exc.authentication(
            "Refresh token superseded by a concurrent refresh; refresh again",
            code="refresh_superseded",
        )

    # ....................... #

    async def refresh_tokens(
        self,
        refresh_token: RefreshTokenCredentials,
    ) -> IssuedTokens:
        if not refresh_token.token:
            raise exc.authentication("Refresh token is required")

        old_session = await self._find_session(refresh_token)

        if old_session is None or old_session.revoked_at is not None:
            raise exc.authentication("Invalid refresh token")

        if old_session.rotated_at is not None:
            if await self._within_reuse_grace(old_session):
                raise await self._superseded(old_session)

            reuse = RefreshTokenReuseError.detected(
                old_session.principal_id,
                old_session.family_id,
            )
            failure: CoreException | None = None

            # The reuse is reported even when this revocation fails (a concurrent refresh
            # can conflict with it, and a conflict may abort the transaction): the caller
            # revokes the family again in a fresh transaction on that signal.
            try:
                await self.revoke_chain_of_tokens(old_session.principal_id, old_session.family_id)

            except CoreException as error:
                failure = error

            # Reuse of a rotated token is the canonical token-theft signal:
            # emitted (best-effort) before the uniform error propagates.
            if self.events is not None:
                await self.events.emit(
                    AuthnEventKind.REFRESH_REUSE_DETECTED,
                    principal_id=old_session.principal_id,
                    tenant_id=old_session.tenant_id,
                )

            raise reuse from failure

        if old_session.expires_at <= utcnow():
            raise exc.authentication("Refresh token expired")

        await self.eligibility.require_authentication_allowed(
            old_session.principal_id,
            for_update=True,
        )

        epoch = await self._hold_epoch(old_session.principal_id)
        now = utcnow()

        refresh_expires_at = now + self.refresh_expires_in

        # Copied from the presented token, whose digest found the session: a refresh is no
        # factor check, so it neither raises ``amr`` nor moves ``auth_time``.
        context = self.refresh_svc.token_context(refresh_token.token)
        new_refresh_token = self.refresh_svc.generate_token(context)
        new_refresh_digest = self._bound_digest(new_refresh_token)

        new_session_cmd = CreateSessionCmd(
            principal_id=old_session.principal_id,
            tenant_id=old_session.tenant_id,
            refresh_digest=new_refresh_digest,
            expires_at=refresh_expires_at,
            family_id=old_session.family_id,
        )
        new_session_id = uuid4()

        # Issued before the row is stored: a refused suite leaves no session behind.
        new_access_token = await self.access_svc.issue_token(
            principal_id=old_session.principal_id,
            tenant_id=old_session.tenant_id,
            session_id=new_session_id,
            family_id=old_session.family_id if epoch is not None else None,
            epoch=epoch,
            context=context,
            policy=self.policy,
            floor=self.floor,
        )

        await self.session_cmd.create(new_session_cmd, id=new_session_id, return_new=False)

        old_session_cmd = UpdateSessionCmd(
            rotated_at=now,
            replaced_by=new_session_id,
        )

        try:
            await self.session_cmd.update(
                old_session.id,
                old_session.rev,
                old_session_cmd,
                return_new=False,
            )

        except CoreException as error:
            # Another write to this session since it was read wins. Only a stale write the
            # store detected leaves the transaction usable to read what won: a refresh within
            # the grace makes this the same overlapping refresh as one that read the rotated
            # row; anything else (a revocation, an aborting backend) keeps the conflict.
            if not detected_stale(error):
                raise

            current = await self.session_qry.find(
                filters={"$values": {"id": old_session.id}},
            )

            if current is None or not await self._within_reuse_grace(current):
                raise

            raise await self._superseded(current) from error

        if self.revocation is not None:
            await self.revocation.rotated(old_session.principal_id, old_session.id)

        if self.events is not None:
            await self.events.emit(
                AuthnEventKind.TOKEN_REFRESHED,
                principal_id=old_session.principal_id,
                tenant_id=old_session.tenant_id,
            )

        return self._issued(new_access_token, new_refresh_token, now=now)

    # ....................... #

    async def reissue_tokens(self, identity: AuthnIdentity) -> IssuedTokens:
        if identity.actor is not None:
            raise exc.authorization(
                "A delegated caller cannot mint a session for the principal it acts for",
                code="delegate_denied",
            )

        session_id = identity.context.session_id if identity.context is not None else None

        if session_id is None:
            raise exc.authorization(
                "This credential has no session to reauthenticate",
                code="reauthentication_unavailable",
            )

        # Taken in the order an issue takes them, so a deactivation cannot interleave.
        await self.eligibility.require_authentication_allowed(
            identity.principal_id,
            for_update=True,
        )

        if self.key_revocation is not None:
            await self.key_revocation.recheck_caller()

        epoch = await self._hold_epoch(identity.principal_id)

        if self.revocation is not None:
            await self.revocation.recheck_caller(identity.principal_id, epoch=epoch)

        old_session = await self._rotatable_session(identity.principal_id, session_id)
        now = utcnow()

        # A factor check: the new session carries the context it produced, not the old one.
        new_refresh_token = self.refresh_svc.generate_token(identity.context)

        new_session_cmd = CreateSessionCmd(
            principal_id=old_session.principal_id,
            tenant_id=old_session.tenant_id,
            refresh_digest=self._bound_digest(new_refresh_token),
            expires_at=now + self.refresh_expires_in,
            family_id=old_session.family_id,
        )
        new_session_id = uuid4()

        # Issued before the row is stored: a refused suite leaves no session behind.
        new_access_token = await self.access_svc.issue_token(
            principal_id=old_session.principal_id,
            tenant_id=old_session.tenant_id,
            session_id=new_session_id,
            family_id=old_session.family_id if epoch is not None else None,
            epoch=epoch,
            context=identity.context,
            policy=self.policy,
            floor=self.floor,
        )

        await self.session_cmd.create(new_session_cmd, id=new_session_id, return_new=False)

        try:
            await self.session_cmd.update(
                old_session.id,
                old_session.rev,
                UpdateSessionCmd(rotated_at=now, replaced_by=new_session_id),
                return_new=False,
            )

        except CoreException as error:
            # A refresh or a revocation wrote the session since it was read; a conflict the
            # backend reports has aborted the transaction and propagates as it is.
            if not detected_stale(error):
                raise

            raise _session_revoked() from error

        if self.revocation is not None:
            await self.revocation.rotated(old_session.principal_id, old_session.id)

        return self._issued(new_access_token, new_refresh_token, now=now)

    # ....................... #

    async def _rotatable_session(self, principal_id: UUID, session_id: str) -> ReadSession:
        """The live session *session_id* names for *principal_id*, row-locked when the open
        transaction holds the store.

        :raises CoreException: ``session_revoked`` for one that is missing, revoked, rotated,
            expired or another principal's.
        """

        try:
            sid = UUID(session_id)

        except ValueError:
            raise _session_revoked() from None

        session = await self.session_qry.find(
            filters={"$values": {"id": sid}},
            for_update=enlisted(self.session_qry),
        )

        if (
            session is None
            or session.revoked_at is not None
            or session.rotated_at is not None
            or session.principal_id != principal_id
            or session.expires_at <= utcnow()
        ):
            raise _session_revoked()

        return session


# ....................... #


def _session_revoked() -> CoreException:
    return exc.authentication("Session revoked", code="session_revoked")
