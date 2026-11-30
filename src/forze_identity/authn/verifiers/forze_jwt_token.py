from datetime import UTC, datetime
from typing import Final, final
from uuid import UUID

import attrs

from forze.application.contracts.authn import (
    AccessTokenCredentials,
    AuthnContext,
    TokenVerifierPort,
    VerifiedAssertion,
)
from forze.application.contracts.document import DocumentQueryPort
from forze.base.exceptions import CoreException, exc
from forze_identity._secure_spec import forbid_cache_and_history

from ..domain.models.session import ReadSession
from ..services import (
    AccessTokenClaims,
    AccessTokenService,
    AdmittedSession,
    SessionRevocation,
    remember_admitted_session,
)

# ----------------------- #

_MAX_AMR: Final = 8
"""Most ``amr`` values a token may carry; forze's own logins write at most four."""

_MAX_AMR_LENGTH: Final = 32
"""Longest ``amr`` value a token may carry."""

# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class ForzeJwtTokenVerifier(TokenVerifierPort):
    """Verify a first-party Forze access JWT and emit a :class:`VerifiedAssertion`.

    Treats ``AccessTokenCredentials.scheme`` as a routing hint only; the underlying
    :class:`AccessTokenService` is the security gate (signature, expiry, issuer, audience).
    The emitted ``issuer`` is taken from the verified ``iss`` claim so that resolvers can
    distinguish first-party Forze tokens from any other JWT-shaped issuer wired on the
    same route.

    When ``session_qry`` is wired, the verifier requires a ``sid`` claim and rejects tokens
    whose session row is missing, revoked, or rotated — so logout and refresh rotation
    invalidate bearer access before JWT ``exp``. The session row must also match token
    ``sub`` (and ``tid`` when both token and session carry tenant metadata).

    With :attr:`revocation`, a token carrying ``fam`` and ``pep`` is checked against cached
    revocation states instead, and the session row is read only on a miss.

    A token carrying ``amr`` or ``auth_time`` yields an assertion whose
    :attr:`~VerifiedAssertion.context` holds them and its ``sid``. One carrying ``sid`` alone,
    as tokens minted before the context existed do, yields a context holding only that session,
    so the session can be reauthenticated; a step-up guard still reads it as no check. One
    carrying none of the three yields none. A malformed ``amr`` (not a list of at most 8
    non-empty strings of at most 32 characters) or ``auth_time`` (not an integer) is refused as
    ``invalid_access_token``.
    """

    access_svc: AccessTokenService
    """Forze JWT access-token service."""

    session_qry: DocumentQueryPort[ReadSession] | None = None
    """When set, enforce session binding via the ``sid`` claim."""

    revocation: SessionRevocation | None = None
    """When set, check tokens that carry ``fam`` and ``pep`` from cached revocation states."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        # A cached or history-enabled session spec would serve a revoked/rotated row
        # from cache (or resurrect a soft-deleted one), defeating the very revocation
        # check below — the same guard every sibling credential verifier applies.
        if self.session_qry is not None:
            forbid_cache_and_history(self.session_qry.spec, label="Session")

        elif self.revocation is not None:
            raise exc.configuration("Revocation states need the session query port")

    # ....................... #

    async def verify_token(
        self,
        credentials: AccessTokenCredentials,
    ) -> VerifiedAssertion:
        claims = await self.access_svc.verify_token(credentials.token)
        context = _context_from_claims(claims)

        if self.session_qry is not None:
            await self._require_active_session(claims)

        issued_at = datetime.fromtimestamp(claims["iat"], tz=UTC)
        expires_at = datetime.fromtimestamp(claims["exp"], tz=UTC)

        return VerifiedAssertion(
            issuer=claims["iss"],
            subject=claims["sub"],
            audience=claims["aud"],
            issuer_tenant_hint=claims.get("tid"),
            issued_at=issued_at,
            expires_at=expires_at,
            claims=dict(claims),
            context=context,
        )

    # ....................... #

    async def _require_active_session(self, claims: AccessTokenClaims) -> None:
        session_id = _uuid_claim(claims.get("sid"))
        family_raw = claims.get("fam")
        pep = claims.get("pep")

        # A token issued before the fast path carries neither, and is checked as before.
        if self.revocation is not None and family_raw is not None and pep is not None:
            if isinstance(pep, bool) or not isinstance(pep, int) or pep < 0:
                raise _invalid_token()

            principal_id = _uuid_claim(claims["sub"])
            family_id = _uuid_claim(family_raw)

            fresh = await self.revocation.check(
                principal_id=principal_id,
                session_id=session_id,
                family_id=family_id,
                pep=pep,
                tenant=claims.get("tid"),
            )
            remember_admitted_session(
                AdmittedSession(
                    principal_id=principal_id,
                    session_id=session_id,
                    family_id=family_id,
                    epoch=pep,
                ),
                fresh=fresh,
            )
            return

        session = await self.session_qry.find(  # type: ignore[union-attr]
            filters={
                "$values": {
                    "id": session_id,
                },
            },
        )

        if session is None or session.revoked_at is not None or session.rotated_at is not None:
            raise exc.authentication(
                "Session revoked",
                code="session_revoked",
            )

        try:
            token_principal_id = UUID(claims["sub"])
        except ValueError as e:
            raise exc.authentication(
                "Invalid access token",
                code="invalid_access_token",
            ) from e

        if session.principal_id != token_principal_id:
            raise exc.authentication(
                "Session does not match token subject",
                code="session_subject_mismatch",
            )

        tid_raw = claims.get("tid")
        if (
            tid_raw is not None
            and session.tenant_id is not None
            and str(session.tenant_id) != tid_raw
        ):
            raise exc.authentication(
                "Session does not match token tenant",
                code="session_tenant_mismatch",
            )

        if self.revocation is not None:
            # A token from before the fast path carries no epoch; its session is still re-read.
            remember_admitted_session(
                AdmittedSession(
                    principal_id=token_principal_id,
                    session_id=session_id,
                    family_id=None,
                    epoch=None,
                ),
            )


# ....................... #


def _invalid_token() -> CoreException:
    return exc.authentication("Invalid access token", code="invalid_access_token")


def _context_from_claims(claims: AccessTokenClaims) -> AuthnContext | None:
    """The authentication context *claims* record: a session-only one for a token carrying
    ``sid`` alone, ``None`` for a token carrying none of ``amr``, ``auth_time`` and ``sid``."""

    sid = claims.get("sid")

    if "amr" not in claims and "auth_time" not in claims:
        return AuthnContext(session_id=sid) if isinstance(sid, str) else None

    amr: object = claims.get("amr", [])
    auth_time: object = claims.get("auth_time")

    if (
        not isinstance(amr, list)
        or len(amr) > _MAX_AMR  # pyright: ignore[reportUnknownArgumentType]
        or not all(isinstance(m, str) and 0 < len(m) <= _MAX_AMR_LENGTH for m in amr)  # pyright: ignore[reportUnknownVariableType]
    ):
        raise _invalid_token()

    if auth_time is not None and (isinstance(auth_time, bool) or not isinstance(auth_time, int)):
        raise _invalid_token()

    try:
        return AuthnContext(
            amr=frozenset(amr),  # pyright: ignore[reportUnknownArgumentType]
            auth_time=None if auth_time is None else datetime.fromtimestamp(auth_time, tz=UTC),
            session_id=sid if isinstance(sid, str) else None,
        )

    except (OverflowError, OSError, ValueError) as e:
        raise _invalid_token() from e


def _uuid_claim(raw: object) -> UUID:
    if not isinstance(raw, str):
        raise _invalid_token()

    try:
        return UUID(raw)

    except ValueError as e:
        raise _invalid_token() from e
