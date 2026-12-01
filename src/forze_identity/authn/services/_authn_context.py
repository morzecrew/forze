"""Reading an authentication context back from a first-party token."""

from datetime import UTC, datetime

from forze.application.contracts.authn import AMR_MAX_METHODS, AuthnContext
from forze.base.exceptions import CoreException

# ----------------------- #


def read_authn_context(
    amr: object,
    auth_time: object,
    *,
    session_id: str | None = None,
) -> AuthnContext:
    """Build the context a token's ``amr`` and ``auth_time`` values record.

    The limits are :class:`AuthnContext`'s own, so a token whose context could be issued is
    always read back, and one carrying anything else never is.

    :param amr: A list of at most :data:`AMR_MAX_METHODS` method names.
    :param auth_time: Unix seconds as an integer, or ``None``.
    :param session_id: The issuer's session the token names, if any.
    :raises ValueError: ``amr`` is not such a list, ``auth_time`` is neither ``None`` nor an
        integer, or a value lies outside what a context holds.
    """

    try:
        return AuthnContext(
            amr=_methods(amr),
            auth_time=_instant(auth_time),
            session_id=session_id,
        )

    except (CoreException, OverflowError, OSError) as e:
        raise ValueError("authentication context out of range") from e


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
