"""Tests for :mod:`forze.base.validators`."""

from __future__ import annotations

import hypothesis.strategies as st
import pytest
from hypothesis import given, settings

from forze.base.exceptions import CoreException, ExceptionKind
from forze.base.validators import NoneValidator, require_bool_args, require_bool_flags


@settings(max_examples=30, deadline=None)
@given(
    values=st.lists(
        st.one_of(st.none(), st.integers(), st.text(max_size=8)),
        min_size=0,
        max_size=8,
    ),
)
def test_exactly_one_property(values: list[object]) -> None:
    non_null = sum(1 for v in values if v is not None)
    assert NoneValidator.exactly_one(*values) == (non_null == 1)


@settings(max_examples=30, deadline=None)
@given(
    values=st.lists(
        st.one_of(st.none(), st.booleans()),
        min_size=0,
        max_size=8,
    ),
)
def test_at_least_one_property(values: list[object]) -> None:
    assert NoneValidator.at_least_one(*values) == any(v is not None for v in values)


def test_all_or_none_empty() -> None:
    assert NoneValidator.all_or_none() is True


def test_all_or_none_mixed_fails() -> None:
    assert NoneValidator.all_or_none(None, 1) is False
    assert NoneValidator.all_or_none(1, 2) is True
    assert NoneValidator.all_or_none(None, None) is True


def test_one_or_none_allows_all_none() -> None:
    assert NoneValidator.one_or_none(None, None) is True
    assert NoneValidator.one_or_none(1, None) is True
    assert NoneValidator.one_or_none(1, 2) is False


class _Owner:
    def __init__(self, **flags: object) -> None:
        self.__dict__.update(flags)


@pytest.mark.parametrize("value", ["false", "", 0, 1, None], ids=repr)
def test_require_bool_flags_refuses_a_non_bool(value: object) -> None:
    owner = _Owner(on=True, door=value)

    with pytest.raises(CoreException) as caught:
        require_bool_flags(owner, "on", "door")

    assert caught.value.kind is ExceptionKind.CONFIGURATION
    assert caught.value.summary == (
        f"_Owner: door must be True or False, not {type(value).__name__}"
    )


def test_require_bool_flags_accepts_true_and_false() -> None:
    require_bool_flags(_Owner(a=True, b=False), "a", "b")


def test_require_bool_flags_optional_takes_none_and_refuses_other_falsy_values() -> None:
    require_bool_flags(_Owner(unset=None, on=True), "unset", "on", optional=True)

    with pytest.raises(CoreException) as caught:
        require_bool_flags(_Owner(unset=0), "unset", optional=True)

    assert caught.value.summary == "_Owner: unset must be True, False or None, not int"


def test_require_bool_args_names_the_function_and_the_argument() -> None:
    require_bool_args("build", strict=True, loose=False)

    with pytest.raises(CoreException) as caught:
        require_bool_args("build", strict=True, loose="false")

    assert caught.value.kind is ExceptionKind.CONFIGURATION
    assert caught.value.summary == "build: loose must be True or False, not str"
