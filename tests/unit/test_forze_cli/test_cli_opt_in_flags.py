"""Flags that control a guarantee accept only ``True`` or ``False``."""

from typing import Any

import pytest

from forze.base.exceptions import CoreException
from forze_cli.ops import AnonymousIdentity, OpsApp
from tests.support import ops_cli_app as sample
from tests.support.opt_in_flags import assert_flag_takes_only_a_bool, flag_case

pytestmark = pytest.mark.unit

# ----------------------- #


@pytest.mark.parametrize(
    ("cls", "flag", "required", "optional"),
    [
        flag_case(
            OpsApp,
            "include_writes",
            registry=sample.REGISTRY,
            runtime=sample.runtime,
            identity=AnonymousIdentity(),
        ),
    ],
)
def test_flag_takes_only_a_bool(
    cls: Any, flag: str, required: dict[str, Any], optional: bool
) -> None:
    assert_flag_takes_only_a_bool(cls, flag, required, optional)


@pytest.mark.parametrize("value", [0, None], ids=repr)
def test_include_writes_type_is_checked_before_the_allowlist(value: object) -> None:
    with pytest.raises(
        CoreException, match=f"include_writes must be True or False, not {type(value).__name__}"
    ):
        OpsApp(
            registry=sample.REGISTRY,
            runtime=sample.runtime,
            identity=AnonymousIdentity(),
            include_writes=value,
            operations=("probe.revoke",),
        )
