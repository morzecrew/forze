"""Which ``FIRESTORE_EMULATOR_HOST`` a :class:`FirestoreClient` accepts.

The SDK reaches any host the variable names without TLS or credentials, so forze accepts a
loopback emulator, and another host only when the client names it an emulator.
"""

import json
import os
from unittest.mock import MagicMock, patch
from uuid import UUID

import pytest
from pydantic import BaseModel

from forze.application.contracts.secrets import SecretRef
from forze.application.execution import ProductionPosture, build_runtime
from forze.base.exceptions import CoreException
from forze_firestore import FirestoreDepsModule
from forze_firestore.kernel.client import FirestoreClient, RoutedFirestoreClient

# ----------------------- #

_T1 = UUID("11111111-1111-1111-1111-111111111111")


async def _initialize(env: dict[str, str], client: FirestoreClient) -> MagicMock:
    with (
        patch("forze_firestore.kernel.client.client.AsyncClient") as sdk,
        patch.dict(os.environ, env),
    ):
        await client.initialize(project_id="p")

    return sdk


# ....................... #


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "emulator_host",
    ["localhost:8080", "127.0.0.1:8080", "127.0.0.2:8080", "[::1]:8080"],
)
async def test_a_loopback_emulator_host_is_accepted(emulator_host: str) -> None:
    sdk = await _initialize({"FIRESTORE_EMULATOR_HOST": emulator_host}, FirestoreClient())

    sdk.assert_called_once_with(project="p", database="(default)")


@pytest.mark.asyncio
@pytest.mark.parametrize("emulator_host", ["firestore-emulator:8080", "10.0.0.5:8080", ""])
async def test_another_emulator_host_needs_the_named_opt_in(emulator_host: str) -> None:
    client = FirestoreClient()

    with pytest.raises(CoreException) as caught:
        await _initialize({"FIRESTORE_EMULATOR_HOST": emulator_host}, client)

    assert caught.value.code == "firestore_emulator_cleartext"
    assert "allow_insecure_emulator" in str(caught.value)
    assert (await client.health())[1] is False


@pytest.mark.asyncio
async def test_an_emulator_host_named_by_the_opt_in_is_accepted_and_warns(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    spy = MagicMock()
    monkeypatch.setattr("forze_firestore.kernel.client.client.logger", spy)

    sdk = await _initialize(
        {"FIRESTORE_EMULATOR_HOST": "firestore-emulator:8080"},
        FirestoreClient(allow_insecure_emulator=True),
    )

    sdk.assert_called_once()
    spy.warning.assert_called_once()
    assert spy.warning.call_args.args == ("firestore.insecure_emulator",)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "emulator_host",
    ["user:s3cret@firestore-emulator:8080", "http://firestore-emulator:8080/p?token=s3cret"],
    ids=["userinfo", "path-query"],
)
async def test_an_emulator_host_secret_reaches_neither_the_warning_nor_the_error(
    monkeypatch: pytest.MonkeyPatch, emulator_host: str
) -> None:
    spy = MagicMock()
    monkeypatch.setattr("forze_firestore.kernel.client.client.logger", spy)
    await _initialize(
        {"FIRESTORE_EMULATOR_HOST": emulator_host}, FirestoreClient(allow_insecure_emulator=True)
    )

    assert spy.warning.call_args.kwargs["emulator_host"] == "firestore-emulator:8080"

    with pytest.raises(CoreException) as caught:
        await _initialize({"FIRESTORE_EMULATOR_HOST": emulator_host}, FirestoreClient())

    assert "s3cret" not in str(caught.value)
    assert caught.value.details == {"emulator_host": "firestore-emulator:8080"}


@pytest.mark.asyncio
@pytest.mark.parametrize("emulator_host", ["user:s3cret@host\uff1a80", "user:s3cret@[::1"])
async def test_an_emulator_host_that_does_not_parse_is_refused_without_echoing_it(
    emulator_host: str,
) -> None:
    with pytest.raises(CoreException) as caught:
        await _initialize(
            {"FIRESTORE_EMULATOR_HOST": emulator_host}, FirestoreClient(allow_insecure_emulator=True)
        )

    assert caught.value.code == "firestore_emulator_invalid_host"
    assert "s3cret" not in str(caught.value)
    assert caught.value.__cause__ is None


@pytest.mark.asyncio
async def test_without_an_emulator_host_the_client_is_the_real_service() -> None:
    env = {k: v for k, v in os.environ.items() if k != "FIRESTORE_EMULATOR_HOST"}

    with (
        patch("forze_firestore.kernel.client.client.AsyncClient") as sdk,
        patch.dict(os.environ, env, clear=True),
    ):
        await FirestoreClient(allow_insecure_emulator=True).initialize(project_id="p")

    sdk.assert_called_once_with(project="p", database="(default)")


# ....................... #


class _Secrets:
    async def resolve_str(self, ref: SecretRef) -> str:
        return json.dumps({"project_id": "p", "database": "(default)"})

    async def exists(self, ref: SecretRef) -> bool:
        return True


def _routed(*, allow_insecure_emulator: bool = False) -> RoutedFirestoreClient:
    return RoutedFirestoreClient(
        secrets=_Secrets(),
        secret_ref_for_tenant=lambda tid: SecretRef(path=f"tenants/{tid}/firestore"),
        tenant_provider=lambda: _T1,
        allow_insecure_emulator=allow_insecure_emulator,
    )


@pytest.mark.asyncio
async def test_a_routed_tenant_client_refuses_another_emulator_host() -> None:
    routed = _routed()
    await routed.startup()

    with (
        patch("forze_firestore.kernel.client.client.AsyncClient") as sdk,
        patch.dict(os.environ, {"FIRESTORE_EMULATOR_HOST": "firestore-emulator:8080"}),
    ):
        with pytest.raises(CoreException) as caught:
            await routed.health()

    assert caught.value.code == "firestore_emulator_cleartext"
    sdk.assert_not_called()
    await routed.close()


@pytest.mark.asyncio
async def test_a_routed_tenant_client_carries_the_opt_in() -> None:
    routed = _routed(allow_insecure_emulator=True)
    await routed.startup()

    with (
        patch("forze_firestore.kernel.client.client.AsyncClient") as sdk,
        patch.dict(os.environ, {"FIRESTORE_EMULATOR_HOST": "firestore-emulator:8080"}),
    ):
        await routed.health()

    sdk.assert_called_once()
    await routed.close()


class _PostureSettings(BaseModel):
    env: str | None = None


def _posture(env: str | None = None) -> ProductionPosture:
    return ProductionPosture(
        settings=_PostureSettings(env=env),
        environment="env",
        non_production=frozenset({"dev"}),
        rules=(),
    )


@pytest.mark.parametrize("routed", [False, True], ids=["static", "routed"])
def test_a_production_posture_refuses_the_emulator_opt_in(routed: bool) -> None:
    client = (
        _routed(allow_insecure_emulator=True)
        if routed
        else FirestoreClient(allow_insecure_emulator=True)
    )

    with pytest.raises(CoreException) as caught:
        build_runtime(FirestoreDepsModule(client=client), posture=_posture())

    assert "firestore_client: " in caught.value.summary


@pytest.mark.parametrize(("allow", "env"), [(True, "dev"), (False, None)], ids=["non-production", "no-opt-in"])
def test_a_production_posture_boots_otherwise(allow: bool, env: str | None) -> None:
    client = FirestoreClient(allow_insecure_emulator=allow)

    build_runtime(FirestoreDepsModule(client=client), posture=_posture(env))


def test_firestore_client_emulator_opt_in_cannot_change_after_construction() -> None:
    import attrs

    from forze_firestore.kernel.client.client import FirestoreClient

    client = FirestoreClient()

    with pytest.raises(attrs.exceptions.FrozenAttributeError):
        client.allow_insecure_emulator = True
