"""Yandex Cloud KMS client lifecycle hooks and step factory."""

from collections.abc import Mapping
from typing import Any, cast, final

import attrs
from pydantic import SecretStr

from forze.application.contracts.deps import DepKey
from forze.application.contracts.execution import LifecycleHook, LifecycleStep
from forze.application.contracts.transport import transport_guard_of
from forze.application.execution.context import ExecutionContext
from forze.application.execution.lifecycle.builtin import ClientShutdownHook

from ...kernel.client import YcKmsClient, YcKmsConfig
from ..deps import YcKmsClientDepKey

# ----------------------- #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class YcKmsStartupHook(LifecycleHook):
    """Startup hook that initializes the Yandex Cloud KMS client from the deps container."""

    iam_token: str | None = attrs.field(default=None, repr=False)
    """Short-lived IAM token."""

    oauth_token: str | None = attrs.field(default=None, repr=False)
    """Long-lived OAuth token."""

    service_account_key: Mapping[str, str] | None = attrs.field(default=None, repr=False)
    """Authorized-key JSON for a service account (the SDK refreshes IAM tokens)."""

    config: YcKmsConfig | None = attrs.field(default=None, repr=False)
    """Optional client config (endpoint, request timeout)."""

    step_id: str = "yckms_lifecycle"
    """The step's id; the leg is judged under ``forze_kms:<step_id>``."""

    # ....................... #

    async def __call__(self, ctx: ExecutionContext) -> None:
        client = cast(YcKmsClient, ctx.deps.provide(YcKmsClientDepKey))

        await client.initialize(
            iam_token=self.iam_token,
            oauth_token=self.oauth_token,
            service_account_key=self.service_account_key,
            config=self.config,
            transport_guard=transport_guard_of(ctx.deps),
            transport_target=f"forze_kms:{self.step_id}",
        )


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class YcKmsShutdownHook(ClientShutdownHook):
    """Shutdown hook that releases the Yandex Cloud KMS client."""

    dep_key: DepKey[Any] = attrs.field(default=YcKmsClientDepKey, init=False)


# ....................... #


def _plain(value: str | SecretStr | None) -> str | None:
    """Unwrap a secret at the wiring boundary; the SDK takes a plain string."""

    return value.get_secret_value() if isinstance(value, SecretStr) else value


# ....................... #


def yckms_lifecycle_step(
    name: str = "yckms_lifecycle",
    *,
    iam_token: str | SecretStr | None = None,
    oauth_token: str | SecretStr | None = None,
    service_account_key: Mapping[str, str] | None = None,
    config: YcKmsConfig | None = None,
) -> LifecycleStep:
    """Build a lifecycle step for Yandex Cloud KMS client init and shutdown.

    :param name: Step name for collision detection.
    :param iam_token: Short-lived IAM token. A ``SecretStr`` is unwrapped here, so
        :class:`~forze_kms.yc.YcKmsSettings` feeds it directly.
    :param oauth_token: Long-lived OAuth token, ``SecretStr`` accepted as above.
    :param service_account_key: Authorized-key JSON for a service account.
    :param config: Optional client config. With no credential the SDK falls back to
        the instance metadata service.
    :returns: Lifecycle step with startup and shutdown hooks.
    """

    return LifecycleStep(
        id=name,
        startup=YcKmsStartupHook(
            step_id=name,
            iam_token=_plain(iam_token),
            oauth_token=_plain(oauth_token),
            service_account_key=service_account_key,
            config=config,
        ),
        shutdown=YcKmsShutdownHook(),
    )
