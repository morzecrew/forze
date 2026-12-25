"""Lifecycle-capable retirement proofs for provisioner tests."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta
from typing import Any

from forze.application.contracts.crypto import KeyRef


class LifecycleProof:
    """A configurable lifecycle-capable proof accepted with ``allow_deletion=True``."""

    def __init__(
        self,
        result: bool | Callable[..., Awaitable[bool]] = True,
        *,
        before_provision: Callable[[KeyRef], Awaitable[None]] | None = None,
    ) -> None:
        self.result = result
        self.before_provision_hook = before_provision
        self.calls: list[tuple[KeyRef, dict[str, Any]]] = []
        self.begun: list[KeyRef] = []
        self.renewed: list[KeyRef] = []
        self.committed: list[KeyRef] = []
        self.released: list[KeyRef] = []
        self.deferred: list[KeyRef] = []
        self.provision_checks: list[KeyRef] = []

    async def __call__(
        self,
        key_ref: KeyRef,
        *,
        key_instance: str | None = None,
        provider_created_at: datetime | None = None,
        present: bool = True,
    ) -> bool:
        evidence: dict[str, Any] = {
            "key_instance": key_instance,
            "provider_created_at": provider_created_at,
            "present": present,
        }
        self.calls.append((key_ref, evidence))
        if callable(self.result):
            return await self.result(key_ref, **evidence)
        return self.result

    async def begin(self, key_ref: KeyRef) -> bool:
        self.begun.append(key_ref)
        return True

    async def renew(self, key_ref: KeyRef) -> bool:
        self.renewed.append(key_ref)
        return True

    @property
    def renew_interval(self) -> timedelta:
        return timedelta(seconds=1)

    async def commit(self, key_ref: KeyRef) -> None:
        self.committed.append(key_ref)

    async def release(self, key_ref: KeyRef) -> None:
        self.released.append(key_ref)

    async def defer(self, key_ref: KeyRef) -> None:
        self.deferred.append(key_ref)

    async def before_provision(self, key_ref: KeyRef) -> None:
        self.provision_checks.append(key_ref)
        if self.before_provision_hook is not None:
            await self.before_provision_hook(key_ref)


class UnfencedLifecycleProof:
    """Four lifecycle methods but no ``before_provision``; provisioning must refuse it."""

    async def __call__(
        self,
        key_ref: KeyRef,
        *,
        key_instance: str | None = None,
        provider_created_at: datetime | None = None,
        present: bool = True,
    ) -> bool:
        return True

    async def begin(self, key_ref: KeyRef) -> bool:
        return True

    async def renew(self, key_ref: KeyRef) -> bool:
        return True

    @property
    def renew_interval(self) -> timedelta:
        return timedelta(seconds=1)

    async def commit(self, key_ref: KeyRef) -> None:
        return None

    async def release(self, key_ref: KeyRef) -> None:
        return None
