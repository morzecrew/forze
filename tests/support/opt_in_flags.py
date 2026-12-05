"""A shared check for opt-in flags that relax a guarantee: only ``True`` or ``False`` builds."""

from typing import Any

import pytest

from forze.base.exceptions import CoreException, ExceptionKind

# ----------------------- #


def flag_case(cls: Any, flag: str, **required: Any) -> Any:
    """A ``pytest.param`` of *cls*, its *flag* and the other arguments it needs to build."""

    return pytest.param(cls, flag, required, id=f"{cls.__name__}.{flag}")


def assert_flag_takes_only_a_bool(cls: Any, flag: str, required: dict[str, Any]) -> None:
    """The text ``"false"`` is refused as configuration; a real ``False`` and ``True`` build."""

    with pytest.raises(CoreException, match=f"{flag} must be True or False, not str") as caught:
        cls(**required, **{flag: "false"})

    assert caught.value.kind is ExceptionKind.CONFIGURATION

    cls(**required, **{flag: False})
    cls(**required, **{flag: True})
