"""Benchmarks for the keyring: the seal and open hot path, field batch decrypt, and KMS requests.

Perf tier (``@pytest.mark.perf``): excluded from ``just test``; run via::

    just perf tests/perf/test_forze_keyring_perf.py

The hot path and the batch decrypt are in the CI perf gate, which compares them with the
merge-base. The steady-load scenarios are not: each runs one round on a virtual clock and
records how many KMS requests a :class:`DataKeyBudget` costs, at ``2**16`` and ``2**20`` seals
per data key and at a five-minute TTL against none. That is the cost side of the
secure-profile numbers, which a cryptographic review settles; nothing here picks them.

Every benchmark records the p50, p95 and p99 of its rounds in ``extra_info``; a steady-load
scenario records those of its single operations instead, with its KMS request counts.
"""

from __future__ import annotations

import asyncio
import math
import time
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import attrs
import pytest
from pydantic import BaseModel

from forze.application.contracts.crypto import (
    AesGcmAead,
    DataKeyBudget,
    KeyRef,
    StaticKeyDirectory,
)
from forze.application.integrations.crypto import EncryptingModelCodec, Keyring
from forze.base.crypto import unpack_envelope
from forze.base.primitives import bind_time_source
from forze.base.serialization import default_model_codec
from forze_kms.local import LocalKeyManagement
from forze_mock import MockKeyManagement

# ----------------------- #

_VALUE = b"v" * 64
_AAD = b"tenant|doc|field"
_MASTER = {"cmk": b"\x07" * 32}


def _ring(kms: Any = None, **kw: Any) -> Keyring:
    return Keyring(
        kms=kms if kms is not None else MockKeyManagement(),
        aead=AesGcmAead(),
        directory=StaticKeyDirectory(KeyRef(key_id="cmk")),
        **kw,
    )


def _percentiles(samples: list[float]) -> dict[str, float]:
    ordered = sorted(samples)

    def rank(q: int) -> float:
        return ordered[min(len(ordered) - 1, max(0, math.ceil(q / 100 * len(ordered)) - 1))]

    return {"p50": rank(50), "p95": rank(95), "p99": rank(99)}


def _record_rounds(benchmark: Any) -> None:
    stats = getattr(benchmark, "stats", None)
    data = list(stats.stats.data) if stats is not None else []

    if data:
        benchmark.extra_info.update(_percentiles(data))


# ....................... #
# the hot path: one seal, one open, against a warm cache keyed by tuples


@pytest.mark.perf
@pytest.mark.perf_gate
def test_keyring_seal_hot_path(benchmark: Any) -> None:
    ring = _ring()
    asyncio.run(ring.warm(None))

    benchmark(lambda: ring.encrypt_sync(_VALUE, tenant=None, aad=_AAD))
    _record_rounds(benchmark)


@pytest.mark.perf
@pytest.mark.perf_gate
def test_keyring_open_hot_path(benchmark: Any) -> None:
    ring = _ring()
    asyncio.run(ring.warm(None))
    blob = ring.encrypt_sync(_VALUE, tenant=None, aad=_AAD)

    benchmark(lambda: ring.decrypt_sync(blob, aad=_AAD))
    _record_rounds(benchmark)


# ....................... #
# a field batch decrypt, the read path of a document query


class _Doc(BaseModel):
    id: str
    a: str
    b: str


def _codec() -> EncryptingModelCodec[_Doc]:
    return EncryptingModelCodec(
        inner=default_model_codec(_Doc),
        cipher=_ring(),
        fields=frozenset({"a", "b"}),
        tenant_provider=lambda: None,
    )


@pytest.mark.perf
@pytest.mark.perf_gate
@pytest.mark.parametrize("n_rows", [1_000, 10_000])
def test_keyring_field_batch_decrypt(benchmark: Any, n_rows: int) -> None:
    codec = _codec()
    asyncio.run(codec.prepare_encrypt())
    rows = [codec.encode_persistence_mapping(_Doc(id=str(i), a="x", b="y")) for i in range(n_rows)]
    asyncio.run(codec.prepare_decrypt(rows))

    benchmark(lambda: codec.decode_mapping_many([dict(r) for r in rows]))
    _record_rounds(benchmark)


# ....................... #
# KMS requests under a steady load


_SEALS = 1 << 18
"""Seals in one scenario: four times ``2**16``, a quarter of ``2**20``."""

_WINDOW = 600.0
"""Virtual seconds the seals are spread over, evenly: ten minutes."""

_READ_EVERY = 64
"""A reader in another process opens every 64th value as it is written, and the first value
written again each time, the way a hot row is read throughout."""


@attrs.define(slots=True)
class _Clock:
    """A monotonic reading the load sets before each operation."""

    t: float = 0.0

    def now(self) -> datetime:
        return datetime(2030, 1, 1, tzinfo=UTC) + timedelta(seconds=self.t)

    def uuid(self):  # type: ignore[no-untyped-def]
        return uuid4()

    def monotonic(self) -> float:
        return self.t


def _steady_load(budget: DataKeyBudget) -> dict[str, Any]:
    clock = _Clock()
    seal_ns: list[float] = []

    with bind_time_source(clock):
        writer = _ring(LocalKeyManagement(dict(_MASTER)), budget=budget)
        reader = _ring(LocalKeyManagement(dict(_MASTER)), budget=budget)
        first = None

        for i in range(_SEALS):
            clock.t = i * _WINDOW / _SEALS
            started = time.perf_counter_ns()
            blob = writer.encrypt_sync(_VALUE, tenant=None, aad=_AAD)
            seal_ns.append(time.perf_counter_ns() - started)

            if i % _READ_EVERY:
                continue

            first = first or unpack_envelope(blob)

            for envelope in (unpack_envelope(blob), first):
                reader.ensure_unwrapped_sync([envelope])
                reader.decrypt_envelope_sync(envelope, aad=_AAD)

    return {
        "kms_generate_requests": writer.stats().data_keys_generated,
        "kms_unwrap_requests": reader.stats().data_keys_unwrapped,
        "seal_max_ns": max(seal_ns),
        **{f"seal_{k}_ns": v for k, v in _percentiles(seal_ns).items()},
    }


@pytest.mark.perf
@pytest.mark.parametrize(
    ("uses", "ttl", "generated", "unwrapped"),
    [
        (1 << 20, None, 1, 1),
        (1 << 20, timedelta(minutes=5), 2, 3),
        (1 << 16, None, 4, 4),
        (1 << 16, timedelta(minutes=5), 4, 5),
    ],
    ids=["2^20-no-ttl", "2^20-5min", "2^16-no-ttl", "2^16-5min"],
)
def test_keyring_kms_requests_under_steady_load(
    benchmark: Any,
    uses: int,
    ttl: timedelta | None,
    generated: int,
    unwrapped: int,
) -> None:
    budget = DataKeyBudget(encrypt_max_uses=uses, encrypt_ttl=ttl, decrypt_ttl=ttl)
    result = benchmark.pedantic(_steady_load, args=(budget,), rounds=1, iterations=1)
    benchmark.extra_info.update(result)

    assert (result["kms_generate_requests"], result["kms_unwrap_requests"]) == (
        generated,
        unwrapped,
    )
