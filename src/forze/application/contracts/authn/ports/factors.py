from collections.abc import Awaitable, Callable, Sequence
from contextlib import AbstractAsyncContextManager
from typing import Protocol
from uuid import UUID

from ..specs import SecondFactor
from ..value_objects import (
    AuthnIdentity,
    AuthnResult,
    FactorCredentials,
    MfaPending,
    TotpEnrolment,
    VerifiedAssertion,
    WebAuthnCeremony,
    WebAuthnRegistrationCredentials,
)

# ----------------------- #


class TotpLifecyclePort(Protocol):  # pragma: no cover
    """Enrol, disable and reset a principal's TOTP authenticator.

    A principal holds at most one confirmed TOTP credential. An enrolment is pending until a
    first valid code confirms it.
    """

    def begin_enrolment(
        self,
        identity: AuthnIdentity,
        *,
        account: str | None = None,
    ) -> Awaitable[TotpEnrolment]:
        """Start an enrolment for the identity's principal.

        :param account: Label shown in the authenticator app; defaults to the principal's
            login, or its id.
        :raises CoreException: ``conflict`` (``totp_already_enrolled``) while a confirmed
            credential exists.
        """
        ...

    def confirm_enrolment(
        self,
        identity: AuthnIdentity,
        enrolment_id: str,
        code: str,
    ) -> Awaitable[None]:
        """Confirm the identity's pending enrolment with a code, making it the credential.

        :raises CoreException: ``authentication`` (``totp_enrolment_invalid``) for an unknown,
            expired, used or foreign enrolment; ``authentication`` (``invalid_credentials``) for
            a wrong code; ``throttled`` (``login_locked``) while the principal is locked out.
        """
        ...

    def disable(self, identity: AuthnIdentity) -> Awaitable[None]:
        """Delete the identity's TOTP credential; nothing happens without one."""
        ...

    def reset(self, principal_id: UUID) -> Awaitable[None]:
        """Delete any principal's TOTP credential, as an administrator."""
        ...


# ....................... #


class TotpVerifierPort(Protocol):  # pragma: no cover
    """Check a TOTP code for a principal.

    The caller counts failures toward its own lockout key, so the same code guessed through
    two flows is counted where each flow belongs.
    """

    def verify_totp(self, principal_id: UUID, code: str) -> Awaitable[VerifiedAssertion]:
        """Accept a code once, for a step later than the last accepted one.

        :returns: An assertion whose context carries ``otp`` and the check's time.
        :raises CoreException: ``authentication`` (``invalid_credentials``) for a wrong,
            replayed or concurrently spent code, or a principal without TOTP.
        """
        ...


# ....................... #


class KnowledgeFactorPort(Protocol):  # pragma: no cover
    """A principal's knowledge factor: the secret the ``password`` factor checks in the
    multi-factor login and in reauthentication.

    The caller keeps the lockout, the events and the context; the port answers only for the
    secret. It is never asked who a login belongs to.
    """

    def enrolled(self, principal_id: UUID) -> Awaitable[bool]:
        """Whether the principal has a secret a check could pass."""
        ...

    def logins(self, principal_id: UUID) -> Awaitable[Sequence[str]]:
        """The logins a password login accepts with this same secret; a check also counts on
        their lockout keys. Empty when the secret opens no login, or the principal has none."""
        ...

    def verify(self, principal_id: UUID, secret: str) -> Awaitable[bool]:
        """Whether *secret* is the principal's.

        :returns: ``False`` for a wrong secret and for a principal without one, taking the
            same time either way.
        :raises CoreException: ``infrastructure`` or ``timeout`` for an outage of the
            adapter's store, which counts toward no lockout. Any other exception counts as a
            failed check before it propagates; ``authentication`` counts as a wrong secret.
        """
        ...


# ....................... #


class RecoveryCodesPort(Protocol):  # pragma: no cover
    """Single-use recovery codes, one set per principal."""

    def generate(self, identity: AuthnIdentity) -> Awaitable[Sequence[str]]:
        """Replace the identity's set with fresh codes, returned only here."""
        ...

    def consume(self, principal_id: UUID, code: str) -> Awaitable[None]:
        """Spend one unused code of the principal.

        :raises CoreException: ``authentication`` (``invalid_credentials``) for a wrong or
            spent code.
        """
        ...

    def remaining(self, identity: AuthnIdentity) -> Awaitable[int]:
        """How many unused codes the identity's set holds."""
        ...


# ....................... #


class MfaPort(Protocol):  # pragma: no cover
    """The second step of a login whose policy asks for more than its first factor.

    A pending login is a single-use ticket: each verification claims one of its attempts
    before the factor is checked, and the one that passes consumes it. Failures count on the
    first factor's lockout key, so they lock that login too, and only the completing step
    resets it.
    """

    def begin(
        self,
        result: AuthnResult,
        *,
        lockout_key: str | None,
    ) -> Awaitable[MfaPending | None]:
        """Decide what a passed first factor still needs.

        :param result: The first factor's result, its identity carrying that check's context.
        :param lockout_key: The first factor's lockout key (the login's digest for a
            password); ``None`` counts on the principal's own key.
        :returns: ``None`` when the login is complete (the first factor's key is then reset,
            unless it is the principal's, and ``LOGIN_SUCCEEDED`` emitted), else the pending
            login.
        """
        ...

    def challenge(
        self,
        ticket: str,
        factor: SecondFactor,
        *,
        origin: str | None = None,
    ) -> Awaitable[TotpEnrolment | WebAuthnCeremony]:
        """Start what the client needs before it verifies: for ``webauthn``, a passkey
        assertion bound to the ticket, whose options list the ticket's principal's passkeys; on
        an enrolment ticket, a TOTP enrolment or a passkey registration for that principal. A
        passkey ceremony is for the relying party *origin* picks (see
        :meth:`WebAuthnCeremonyPort.begin_registration`), and lists the passkeys there.

        :raises CoreException: ``authentication`` (``mfa_ticket_invalid``) for an unknown,
            expired, used or spent ticket; ``precondition`` (``factor_unavailable``) for a
            factor the ticket does not list or the policy no longer offers, or one with nothing
            to start; ``throttled`` (``login_locked``) while the ticket's key is locked.
        """
        ...

    def verify(
        self,
        ticket: str,
        credentials: FactorCredentials | WebAuthnRegistrationCredentials,
        *,
        enrolment_id: str | None = None,
        registration_tx: Callable[[], AbstractAsyncContextManager[object]] | None = None,
    ) -> Awaitable[AuthnResult]:
        """Check the second factor, or on an enrolment ticket confirm the TOTP enrolment
        *enrolment_id* names or register the passkey, and consume the ticket.

        :param registration_tx: Opens the transaction a passkey registration on an enrolment
            ticket is checked and stored in, with the ticket's spend. On a store that rolls back,
            a refused one keeps its ceremony; on one that locks the principal's row, as Postgres
            does, the lock lasts until the passkey commits. The ticket's attempt and a failure
            are counted outside it, so neither rolls back.

        :returns: The completed login, whose identity's context holds both factors' methods
            and ``mfa``, and the first factor's ``auth_time``.
        :raises CoreException: as :meth:`challenge`, and ``authentication``
            (``invalid_credentials``) for a wrong factor.
        """
        ...
