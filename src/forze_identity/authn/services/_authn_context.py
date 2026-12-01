"""Reading an authentication context back from a first-party token."""

from datetime import UTC, datetime
from typing import Final

from forze.application.contracts.authn import AMR_MAX_METHODS, AuthnContext
from forze.base.exceptions import CoreException

# ----------------------- #

ABSENT: Final = object()
"""Stands for a claim the token does not carry, as opposed to one carrying ``null``."""

# ....................... #


def read_authn_context(
    amr: object,
    auth_time: object,
    *,
    session_id: str | None = None,
) -> AuthnContext | None:
    """Build the context a token's ``amr`` and ``auth_time`` values record.

    The limits are :class:`AuthnContext`'s own, so a token whose context could be issued is
    always read back, and one carrying anything else never is. A token carrying neither value
    records no check: it reads as a context holding only *session_id*, so its session can be
    reauthenticated, or as none without a session.

    :param amr: A list of at most :data:`AMR_MAX_METHODS` method names, or :data:`ABSENT`.
    :param auth_time: Unix seconds as an integer, ``None``, or :data:`ABSENT`.
    :param session_id: The issuer's session the token names, if any.
    :raises ValueError: ``amr`` is not such a list, ``auth_time`` is neither ``None`` nor an
        integer, or a value lies outside what a context holds.
    """

    if amr is ABSENT and auth_time is ABSENT:
        return AuthnContext(session_id=session_id) if session_id is not None else None

    try:
        return AuthnContext(
            amr=_methods([] if amr is ABSENT else amr),
            auth_time=_instant(None if auth_time is ABSENT else auth_time),
            session_id=session_id,
        )

    except (CoreException, OverflowError, OSError) as e:
        raise ValueError("authentication context out of range") from e


def written_context(context: AuthnContext | None) -> AuthnContext | None:
    """The context a token should carry: *context*, or none for one recording no check (a
    session id alone), so a session-only context is never written as an empty ``amr``."""

    if context is None or (not context.amr and context.auth_time is None):
        return None

    return context


# ....................... #


def _methods(amr: object) -> frozenset[str]:
    if (
        not isinstance(amr, list)
        or len(amr) > AMR_MAX_METHODS  # pyright: ignore[reportUnknownArgumentType]
        or not all(isinstance(m, str) for m in amr)  # pyright: ignore[reportUnknownVariableType]
    ):
        raise ValueError(f"amr must be a list of at most {AMR_MAX_METHODS} strings")

    return frozenset(amr)  # pyright: ignore[reportUnknownArgumentType]


def _instant(auth_time: object) -> datetime | None:
    if auth_time is None:
        return None

    if isinstance(auth_time, bool) or not isinstance(auth_time, int):
        raise ValueError("auth_time must be an integer")

    return datetime.fromtimestamp(auth_time, tz=UTC)
