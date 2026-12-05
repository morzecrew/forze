from forze.base.exceptions import exc

# ----------------------- #


def require_bool_flags(owner: object, *names: str, optional: bool = False) -> None:
    """Refuse a flag of *owner* that is not exactly ``True`` or ``False``.

    Called from ``__attrs_post_init__`` for each boolean that controls a guarantee, in
    either direction, so only a real :class:`bool` can switch it.

    :param owner: The configured instance; its class name is quoted in the error.
    :param names: The attribute names of the flags to check.
    :param optional: Also accept ``None``, for a flag whose unset value defers to another.
    :raises CoreException: ``configuration``, naming the class, the flag and the type
        received, for the first flag that is not a :class:`bool`.
    """

    _require_bools(
        type(owner).__name__,
        {name: getattr(owner, name) for name in names},
        optional=optional,
    )


# ....................... #


def require_bool_args(where: str, /, **flags: object) -> None:
    """Refuse a keyword argument of the function *where* that is not ``True`` or ``False``.

    :param where: The function's name, quoted in the error.
    :param flags: The flag arguments, by name.
    :raises CoreException: ``configuration``, naming the function, the argument and the type
        received, for the first argument that is not a :class:`bool`.
    """

    _require_bools(where, flags, optional=False)


# ....................... #


def _require_bools(where: str, flags: dict[str, object], *, optional: bool) -> None:
    allowed = "True, False or None" if optional else "True or False"

    for name, value in flags.items():
        if isinstance(value, bool) or (optional and value is None):
            continue

        raise exc.configuration(
            f"{where}: {name} must be {allowed}, not {type(value).__name__}",
        )


# ....................... #


class NoneValidator:
    """Validator for None values."""

    @staticmethod
    def exactly_one(*values: object) -> bool:
        """Validate that exactly one of the values is not None."""

        already_found = False

        for v in values:
            if v is not None:
                if already_found:
                    return False

                already_found = True

        return already_found

    # ....................... #

    @staticmethod
    def at_least_one(*values: object) -> bool:
        """Validate that at least one of the values is not None."""

        return any(v is not None for v in values)

    # ....................... #

    @staticmethod
    def all_or_none(*values: object) -> bool:
        """Validate that either all of the values are None or all of the values are not None."""

        if not values:
            return True

        first_is_none = values[0] is None

        return all((v is None) == first_is_none for v in values)

    # ....................... #

    @classmethod
    def one_or_none(cls, *values: object) -> bool:
        """Validate that exactly one of the values is not None or all of the values are None."""

        already_found = False

        for v in values:
            if v is not None:
                if already_found:
                    return False

                already_found = True

        return True
