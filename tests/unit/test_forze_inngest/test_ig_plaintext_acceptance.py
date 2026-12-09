"""The plaintext declaration does not govern Inngest events yet.

The receive side cannot tell which event specs seal (``DurableFunctionEventSpec.encrypt`` lives
on the sender), so judging an unsealed event would refuse, under ``reject``, every event whose
spec never sealed. Until it can tell, an unsealed event runs in every mode and counts nothing.
"""

from typing import Any

import pytest
from pydantic import BaseModel

from forze.application.contracts.crypto import (
    AesGcmAead,
    KeyRef,
    KeyringDepKey,
    PlaintextAcceptance,
    PlaintextAcceptanceDepKey,
    StaticKeyDirectory,
    plaintext_reads,
)
from forze.application.contracts.durable.function import (
    DurableFunctionEventTrigger,
    DurableFunctionInvokeSpec,
    DurableFunctionSpec,
)
from forze.application.execution import Deps
from forze.application.integrations.crypto import Keyring
from forze_inngest import InngestClient, InngestFunctionBinding, register_functions
from forze_mock import MockKeyManagement
from tests.support.execution_context import context_from_deps

pytestmark = pytest.mark.unit


class _In(BaseModel):
    value: str


class _Out(BaseModel):
    ok: bool = True


class _FakeEvent:
    def __init__(self, name: str, data: dict[str, Any]) -> None:
        self.name = name
        self.data = data


class _FakeContext:
    def __init__(self, name: str, data: dict[str, Any]) -> None:
        self.event = _FakeEvent(name, data)
        self.step = object()
        self.run_id = "01JRUN000000000000000000"


@pytest.mark.parametrize("default", ["tolerate", "reject"])
async def test_an_unsealed_event_runs_and_counts_nothing(default: Any) -> None:
    calls: list[str] = []

    async def handler(args: _In) -> _Out:
        calls.append(args.value)
        return _Out()

    keyring = Keyring(
        kms=MockKeyManagement(),
        aead=AesGcmAead(),
        directory=StaticKeyDirectory(KeyRef(key_id="cmk")),
    )
    declared = PlaintextAcceptance(default=default)
    deps = Deps.plain({KeyringDepKey: keyring, PlaintextAcceptanceDepKey: declared})
    spec = DurableFunctionSpec(
        name="on-x",
        run=DurableFunctionInvokeSpec(args_type=_In, return_type=_Out),
        triggers=(DurableFunctionEventTrigger(event="app/x"),),
    )
    binding = InngestFunctionBinding(spec=spec, handler_factory=lambda _ctx: handler)
    fn = register_functions(
        InngestClient(app_id="forze-plaintext-test"),
        [binding],
        ctx_factory=lambda: context_from_deps(deps),
    )[0]
    before = plaintext_reads()

    await fn._handler(_FakeContext("app/x", {"value": "ok"}))  # pyright: ignore[reportPrivateUsage]

    assert calls == ["ok"]
    assert plaintext_reads() == before
