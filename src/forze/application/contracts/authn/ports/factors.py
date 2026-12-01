from collections.abc import Awaitable, Sequence
from typing import Protocol
from uuid import UUID

from ..value_objects import AuthnIdentity, TotpEnrolment, VerifiedAssertion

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
