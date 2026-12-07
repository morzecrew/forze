"""``http_lifecycle_step`` starts the plain client it was built for, and refuses any other."""

from unittest.mock import MagicMock

import pytest

from forze.application.contracts.deps import Deps
from forze.application.contracts.secrets import SecretsDepKey
from forze.application.execution import build_runtime
from forze.base.exceptions import CoreException, ExceptionKind
from forze_http import http_lifecycle_step
from forze_http.execution.deps.module import HttpDepsModule
from forze_http.kernel.client import RoutedHttpClient

# ----------------------- #


async def test_a_routed_client_is_refused_naming_the_step_that_starts_it() -> None:
    routed = RoutedHttpClient(
        secrets=MagicMock(), secret_ref_for_tenant={}, tenant_provider=lambda: None
    )
    runtime = build_runtime(
        HttpDepsModule(client=routed),
        deps=Deps.plain({SecretsDepKey: MagicMock()}),
        lifecycle_steps=http_lifecycle_step(),
    )

    with pytest.raises(CoreException, match="routed_client_lifecycle_step") as raised:
        async with runtime.scope():
            pass

    assert raised.value.kind is ExceptionKind.CONFIGURATION
