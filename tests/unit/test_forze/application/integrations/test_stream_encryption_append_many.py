"""The encrypting stream command's batch: sealed first, then handed on whole.

# covers: forze.application.integrations.stream.encryption.EncryptingStreamCommand.append_many
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any, final

import attrs
import pytest
from pydantic import BaseModel

from forze.application.contracts.crypto import is_encrypted_payload
from forze.application.contracts.stream import StreamAppend, StreamCommandPort, StreamSpec
from forze.application.contracts.tenancy import TenantIdentity
from forze.application.integrations.stream.encryption import EncryptingStreamCommand
from forze.base.serialization import PydanticModelCodec

# ----------------------- #

pytestmark = pytest.mark.asyncio


class _Msg(BaseModel):
    body: str


@final
@attrs.define(slots=True, kw_only=True)
class _Cipher:
    """Seals by tagging the bytes; refuses the call numbered *refuse* (1-based)."""

    refuse: int | None = None
    calls: int = 0

    async def encrypt(
        self, plaintext: bytes, *, tenant: TenantIdentity | None, aad: bytes = b""
    ) -> bytes:
        self.calls += 1

        if self.calls == self.refuse:
            raise RuntimeError("key unavailable")

        return b"sealed:" + plaintext

    async def decrypt(
        self, blob: bytes, *, aad: bytes = b"", tenant: TenantIdentity | None = None
    ) -> bytes:  # pragma: no cover - never read back here
        return blob.removeprefix(b"sealed:")


@final
@attrs.define(slots=True, kw_only=True)
class _Inner(StreamCommandPort[Any]):
    batches: list[list[StreamAppend[Any]]] = attrs.field(factory=list)

    async def append(
        self,
        stream: str,
        payload: Any,
        *,
        type: str | None = None,
        key: str | None = None,
        timestamp: datetime | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> str:  # pragma: no cover - the wrapper hands batches on whole
        raise AssertionError("append_many must not fall back to append")

    async def append_many(self, items: Sequence[StreamAppend[Any]]) -> list[str]:
        self.batches.append(list(items))
        return [f"id-{i}" for i in range(len(items))]


def _command(cipher: _Cipher, inner: _Inner) -> EncryptingStreamCommand[_Msg]:
    return EncryptingStreamCommand(
        inner=inner,
        spec=StreamSpec(
            name="s",
            codec=PydanticModelCodec(model_type=_Msg),
            encryption="end_to_end",  # type: ignore[arg-type]
        ),
        cipher=cipher,
        tenant_provider=lambda: None,
    )


def _items(*bodies: str) -> list[StreamAppend[_Msg]]:
    return [StreamAppend(stream="s", payload=_Msg(body=b), key=b) for b in bodies]


# ....................... #


async def test_every_payload_is_sealed_and_the_batch_handed_on_in_one_call() -> None:
    inner = _Inner()

    ids = await _command(_Cipher(), inner).append_many(_items("a", "b"))

    assert ids == ["id-0", "id-1"]
    (batch,) = inner.batches
    assert [item.key for item in batch] == ["a", "b"]
    assert all(is_encrypted_payload(item.payload) for item in batch)


async def test_a_payload_that_cannot_be_sealed_appends_nothing() -> None:
    inner = _Inner()

    with pytest.raises(RuntimeError, match="key unavailable"):
        await _command(_Cipher(refuse=2), inner).append_many(_items("a", "b", "c"))

    assert inner.batches == []
