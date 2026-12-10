"""Lifecycle hooks for Meilisearch client initialization and shutdown."""

from typing import Any, cast, final

import attrs
from pydantic import SecretStr

from forze.application.contracts.deps import DepKey
from forze.application.contracts.execution import LifecycleHook, LifecycleStep
from forze.application.contracts.transport import transport_guard_of
from forze.application.execution import ExecutionContext
from forze.application.execution.lifecycle.builtin import (
    ClientShutdownHook,
)
from forze.base.serialization.pydantic import pydantic_secret_converter
from forze_meilisearch.execution.deps.keys import MeilisearchClientDepKey
from forze_meilisearch.kernel.client import (
    MeilisearchClient,
    MeilisearchConfig,
)

# ----------------------- #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class MeilisearchStartupHook(LifecycleHook):
    """Initialize the Meilisearch async client from configuration."""

    url: str
    api_key: SecretStr | None = attrs.field(
        default=None,
        converter=attrs.converters.optional(pydantic_secret_converter),
        repr=False,
    )
    config: MeilisearchConfig = attrs.field(factory=MeilisearchConfig, repr=False)

    step_id: str = "meilisearch_lifecycle"
    """The step's id; the leg is judged under ``forze_meilisearch:<step_id>``."""

    # ....................... #

    async def __call__(self, ctx: ExecutionContext) -> None:
        client = cast(MeilisearchClient, ctx.deps.provide(MeilisearchClientDepKey))
        await client.initialize(
            self.url,
            self.api_key,
            config=self.config,
            transport_guard=transport_guard_of(ctx.deps),
            transport_target=f"forze_meilisearch:{self.step_id}",
        )


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class MeilisearchShutdownHook(ClientShutdownHook):
    """Close the Meilisearch client."""

    dep_key: DepKey[Any] = attrs.field(default=MeilisearchClientDepKey, init=False)
    close_method: str = attrs.field(default="aclose", init=False)


# ....................... #


def meilisearch_lifecycle_step(
    name: str = "meilisearch_lifecycle",
    *,
    url: str,
    api_key: str | SecretStr | None = None,
    config: MeilisearchConfig | None = None,
) -> LifecycleStep:
    """Build a lifecycle step for Meilisearch client init and shutdown."""

    return LifecycleStep(
        id=name,
        startup=MeilisearchStartupHook(
            url=url,
            api_key=api_key,  # type: ignore[arg-type]
            config=config or MeilisearchConfig(),
            step_id=name,
        ),
        shutdown=MeilisearchShutdownHook(),
    )
