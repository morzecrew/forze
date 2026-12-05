"""A shared check for flags that relax a guarantee when on, or hold one when on by default.

Only a real ``True`` or ``False`` builds; an optional flag also takes ``None``.
"""

from typing import Any

import pytest

from forze.base.exceptions import CoreException, ExceptionKind

# ----------------------- #


def flag_case(cls: Any, flag: str, **required: Any) -> Any:
    """A ``pytest.param`` of *cls*, its *flag* and the other arguments it needs to build."""

    return pytest.param(cls, flag, required, False, id=f"{cls.__name__}.{flag}")


def optional_flag_case(cls: Any, flag: str, **required: Any) -> Any:
    """As :func:`flag_case`, for a flag whose ``None`` defers to another setting."""

    return pytest.param(cls, flag, required, True, id=f"{cls.__name__}.{flag}")


def assert_flag_takes_only_a_bool(
    cls: Any,
    flag: str,
    required: dict[str, Any],
    optional: bool,
) -> None:
    """``"false"``, ``0`` and (unless *optional*) ``None`` are refused as configuration."""

    refused: tuple[object, ...] = ("false", 0) if optional else ("false", 0, None)

    for value in refused:
        with pytest.raises(
            CoreException, match=rf"{flag} must be True.* not {type(value).__name__}"
        ) as caught:
            cls(**required, **{flag: value})

        assert caught.value.kind is ExceptionKind.CONFIGURATION

    for value in (False, True, None) if optional else (False, True):
        cls(**required, **{flag: value})
