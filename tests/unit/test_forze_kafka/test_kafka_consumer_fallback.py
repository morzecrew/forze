"""A Kafka consumer admitted under the latest guard falls back across the bootstrap list (#1184 §2)."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, ClassVar

import pytest

from forze.application.contracts.transport import (
    KEX_UNMET,
    PLAINTEXT,
    TRANSPORT_REFUSED,
    TlsFloor,
    TransportGuard,
    TransportLeg,
    TransportPolicy,
)
from forze.base.exceptions import CoreException, exc
from forze_kafka.kernel.client import KafkaClient, KafkaConfig
from forze_kafka.kernel.client import client as client_module

# ----------------------- #

_SSL = KafkaConfig(security_protocol="SSL")


@dataclass
class _Admission:
    leg: TransportLeg
    context: Any
    alternative: bool
    owner: Any


class _Evidence:
    """Evidence double reporting each origin's shortfall by origin."""

    def __init__(self, shortfalls: dict[tuple[str, int], str] | None = None) -> None:
        self.shortfalls = shortfalls or {}

    def shortfall(self, target: str, origin: tuple[str, int], context: Any) -> str | None:
        return self.shortfalls.get(origin)


class _Guard:
    """Guard double refusing configured hosts by rule and recording every admission."""

    def __init__(
        self,
        policy: TransportPolicy | None = None,
        *,
        failures: dict[str, tuple[str, ...]] | None = None,
        shortfalls: dict[tuple[str, int], str] | None = None,
    ) -> None:
        self.policy = policy if policy is not None else TransportPolicy()
        self.failures = dict(failures or {})
        self.evidence = _Evidence(shortfalls)
        self.calls: list[_Admission] = []
        self.forgotten: list[Any] = []

    def policy_for(self, target: str) -> TransportPolicy:
        return self.policy

    def check(self, leg: TransportLeg) -> None:
        return None

    @contextmanager
    def changing(self, replacement: TransportGuard) -> Iterator[None]:
        yield

    def admit(
        self,
        leg: TransportLeg,
        *,
        owner: Any = None,
        context: Any = None,
        alternative: bool = False,
        **kwargs: Any,
    ) -> None:
        self.calls.append(
            _Admission(leg=leg, context=context, alternative=alternative, owner=owner)
        )
        rules = self.failures.get(leg.host or "")

        if rules is not None:
            raise exc.configuration(
                "Transport refused",
                code=TRANSPORT_REFUSED,
                details={"target": leg.target, "rules": list(rules)},
            )

    def forget(self, owner: Any) -> None:
        self.forgotten.append(owner)


class _Recorder:
    built: ClassVar[list[str]] = []

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self.built.append(type(self).__name__)

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        return None

    async def close(self) -> None:
        return None

    def subscribe(self, **kwargs: Any) -> None:
        return None


class _Producer(_Recorder): ...


class _Admin(_Recorder): ...


class _Consumer(_Recorder): ...


@pytest.fixture
def built(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    monkeypatch.setattr(_Recorder, "built", [])
    monkeypatch.setattr(client_module, "AIOKafkaProducer", _Producer)
    monkeypatch.setattr(client_module, "AIOKafkaAdminClient", _Admin)
    monkeypatch.setattr(client_module, "AIOKafkaConsumer", _Consumer)

    return _Recorder.built


async def _opened(
    bootstrap: str,
    *,
    guard: _Guard | None = None,
    config: KafkaConfig = _SSL,
) -> tuple[KafkaClient, _Guard]:
    guard = guard if guard is not None else _Guard()
    client = KafkaClient()
    await client.initialize(bootstrap, config=config, transport_guard=guard)

    return client, guard


def _hosts(guard: _Guard, *, alternative: bool | None = None) -> list[str]:
    return [
        call.leg.host or ""
        for call in guard.calls
        if alternative is None or call.alternative is alternative
    ]


# ....................... #


@pytest.mark.parametrize("entry", ["get_consumer", "new_transient_consumer"])
async def test_a_consumer_falls_back_when_the_opened_bootstrap_server_no_longer_passes(
    built: list[str], entry: str
) -> None:
    client, guard = await _opened("a.example:9093,b.example:9093")
    opened = client.transport_leg
    guard.failures = {"a.example": (KEX_UNMET,)}
    guard.calls.clear()

    if entry == "get_consumer":
        consumer = await client.get_consumer(group="g", member="m", topics=["t"])
    else:
        consumer = await client.new_transient_consumer()

    assert consumer is not None
    assert "_Consumer" in built
    # The opened server is tried first, then every other listed server in order until one passes.
    assert _hosts(guard, alternative=False) == ["a.example"]
    assert _hosts(guard, alternative=True) == ["b.example"]
    # The producer/admin leg and the opened leg stay on the startup-passed server.
    assert client.transport_leg is opened
    assert client.transport_leg is not None and client.transport_leg.host == "a.example"
    await client.close()


async def test_a_consumer_fallback_tries_all_listed_servers_in_order(
    built: list[str],
) -> None:
    guard = _Guard(failures={"a.example": (KEX_UNMET,)})
    client, guard = await _opened("a.example:9093,b.example:9093,c.example:9093", guard=guard)
    # Built on its second server; the first is short and the third was never tried.
    assert client.transport_leg is not None and client.transport_leg.host == "b.example"
    guard.failures = {
        "a.example": (KEX_UNMET,),
        "b.example": (KEX_UNMET,),
    }
    guard.calls.clear()

    await client.new_transient_consumer()

    assert _hosts(guard, alternative=False) == ["b.example"]
    assert _hosts(guard, alternative=True) == ["a.example", "c.example"]
    await client.close()


async def test_a_consumer_admission_probes_each_listed_server_at_most_once(
    built: list[str],
) -> None:
    guard = _Guard(failures={"a.example": (KEX_UNMET,)})
    client, guard = await _opened("a.example:9093,b.example:9093,c.example:9093", guard=guard)
    assert client.transport_leg is not None and client.transport_leg.host == "b.example"
    guard.failures = {
        "a.example": (KEX_UNMET,),
        "b.example": (KEX_UNMET,),
    }
    guard.calls.clear()

    await client.new_transient_consumer()

    # The opened server is probed once by the initial check, every other server once by fallback.
    assert _hosts(guard) == ["b.example", "a.example", "c.example"]
    await client.close()


async def test_a_consumer_fallback_uses_the_latest_guard(
    built: list[str],
) -> None:
    client, old = await _opened("a.example:9093,b.example:9093")
    replacement = _Guard(failures={"a.example": (KEX_UNMET,)})

    with pytest.raises(CoreException) as caught:
        await client.initialize(
            "a.example:9093,b.example:9093",
            config=_SSL,
            transport_guard=replacement,
            transport_target="forze_kafka:later",
        )

    assert caught.value.code == TRANSPORT_REFUSED
    old.calls.clear()
    replacement.calls.clear()

    await client.new_transient_consumer()

    assert old.calls == []
    assert _hosts(replacement, alternative=False) == ["a.example"]
    assert _hosts(replacement, alternative=True) == ["b.example"]
    assert {call.leg.target for call in replacement.calls} == {"forze_kafka:later"}
    await client.close()


async def test_a_fallback_consumer_refusal_names_each_shortfall_by_position(
    built: list[str],
) -> None:
    guard = _Guard(failures={"a.example": (KEX_UNMET,)})
    client, guard = await _opened("a.example:9093,b.example:9093,c.example:9093", guard=guard)
    guard.failures = dict.fromkeys(("a.example", "b.example", "c.example"), (KEX_UNMET,))
    guard.evidence.shortfalls = {
        ("a.example", 9093): "not_verified",
        ("b.example", 9093): "failed",
        ("c.example", 9093): "not_verified",
    }
    guard.calls.clear()

    with pytest.raises(CoreException) as caught:
        await client.new_transient_consumer()

    assert caught.value.code == TRANSPORT_REFUSED
    assert caught.value.details == {
        "target": caught.value.details["target"],
        "rules": [KEX_UNMET],
        "servers": ["not_verified", "failed", "not_verified"],
    }
    rendered = f"{caught.value} {caught.value.details}"
    assert all(host not in rendered for host in ("a.example", "b.example", "c.example"))
    assert _hosts(guard) == ["b.example", "a.example", "c.example"]
    assert _hosts(guard, alternative=False) == ["b.example"]
    assert _hosts(guard, alternative=True) == ["a.example", "c.example"]
    assert "_Consumer" not in built
    await client.close()


async def test_a_non_key_exchange_consumer_refusal_does_not_fall_back(
    built: list[str],
) -> None:
    client, guard = await _opened("a.example:9093,b.example:9093")
    guard.failures = {"a.example": (PLAINTEXT,)}
    guard.calls.clear()

    with pytest.raises(CoreException) as caught:
        await client.new_transient_consumer()

    assert caught.value.details == {"target": "forze_kafka:KafkaClient", "rules": [PLAINTEXT]}
    assert _hosts(guard) == ["a.example"]
    assert "_Consumer" not in built
    await client.close()


async def test_a_non_key_exchange_fallback_refusal_is_raised_on_the_first_server(
    built: list[str],
) -> None:
    guard = _Guard(failures={"a.example": (KEX_UNMET,)})
    client, guard = await _opened("a.example:9093,b.example:9093,c.example:9093", guard=guard)
    assert client.transport_leg is not None and client.transport_leg.host == "b.example"
    guard.failures = {
        "a.example": (PLAINTEXT,),
        "b.example": (KEX_UNMET,),
        "c.example": (KEX_UNMET,),
    }
    guard.calls.clear()

    with pytest.raises(CoreException) as caught:
        await client.new_transient_consumer()

    assert caught.value.details == {"target": "forze_kafka:KafkaClient", "rules": [PLAINTEXT]}
    assert _hosts(guard, alternative=False) == ["b.example"]
    assert _hosts(guard, alternative=True) == ["a.example"]
    await client.close()


async def test_a_consumer_fallback_keeps_the_tls_floor_and_the_opening_context(
    built: list[str],
) -> None:
    guard = _Guard(TransportPolicy(min_tls=TlsFloor.TLS1_3))
    client, guard = await _opened("a.example:9093,b.example:9093", guard=guard)
    opened_context = guard.calls[0].context
    guard.failures = {"a.example": (KEX_UNMET,)}
    guard.calls.clear()

    await client.new_transient_consumer()

    fallback = [call for call in guard.calls if call.alternative]
    assert [call.leg.host for call in fallback] == ["b.example"]
    assert all(call.leg.min_tls is TlsFloor.TLS1_3 for call in fallback)
    assert all(call.leg.policy_context for call in fallback)
    assert all(call.context is opened_context for call in fallback)
    await client.close()


@pytest.mark.parametrize(
    ("later_ca", "anchored"),
    [("/etc/later-ca.pem", False), (None, True)],
    ids=["other-ca", "same-ca"],
)
async def test_a_fallback_probe_trusts_the_opening_anchors_only(
    built: list[str], later_ca: str | None, anchored: bool
) -> None:
    client, _ = await _opened("a.example:9093,b.example:9093")
    replacement = _Guard(
        TransportPolicy(ca_file=later_ca),
        failures={"a.example": (KEX_UNMET,)},
    )

    with pytest.raises(CoreException):
        await client.initialize(
            "a.example:9093,b.example:9093",
            config=_SSL,
            transport_guard=replacement,
        )

    replacement.calls.clear()
    await client.new_transient_consumer()

    fallback = [call for call in replacement.calls if call.alternative]
    assert [call.leg.host for call in fallback] == ["b.example"]
    assert all(call.leg.accepts_context is anchored for call in fallback)
    await client.close()
