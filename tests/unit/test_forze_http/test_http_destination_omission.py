"""Dropped destinations are counted per event and overflow logged once per episode/adoption."""

from __future__ import annotations

from unittest.mock import MagicMock

import httpx
import pytest

from forze.application.contracts.transport import TransportGuard, TransportPolicy
from forze.application.contracts.transport.evidence import MAX_ORIGINS
from forze_http.kernel.client import HttpClient
from forze_http.kernel.client import client as client_module


@pytest.fixture(autouse=True)
def _no_env_proxy(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in (
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "ALL_PROXY",
        "http_proxy",
        "https_proxy",
        "all_proxy",
    ):
        monkeypatch.delenv(name, raising=False)


@pytest.fixture
def spy(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    logger = MagicMock()
    monkeypatch.setattr(client_module, "logger", logger)

    return logger


async def _open(target: str = "forze_http:t1") -> HttpClient:
    client = HttpClient()
    await client.initialize(
        transport=httpx.MockTransport(lambda request: httpx.Response(200)),
        transport_guard=TransportGuard(policy=TransportPolicy()),
        transport_target=target,
    )

    return client


async def _fill_cap(client: HttpClient) -> None:
    for index in range(MAX_ORIGINS):
        await client.request("GET", f"https://h{index}.example/x")


async def test_record_cap_counts_every_drop_and_warns_once(spy: MagicMock) -> None:
    client = await _open()

    try:
        for index in range(MAX_ORIGINS + 2):
            await client.request("GET", f"https://h{index}.example/x")

        assert client._HttpClient__destinations_omitted == 2  # type: ignore[attr-defined]
        destinations = client._HttpClient__destinations  # type: ignore[attr-defined]
        assert [entry[0] for entry in destinations] == [
            f"https://h{index}.example" for index in range(MAX_ORIGINS)
        ]

        spy.warning.assert_called_once()
        kwargs = spy.warning.call_args.kwargs
        assert kwargs["target"] == "forze_http:t1"
        assert kwargs["count"] == 1

    finally:
        await client.close()


async def test_repeated_drops_of_one_origin_count_each_event_without_spam(
    spy: MagicMock,
) -> None:
    client = await _open()

    try:
        await _fill_cap(client)
        for _ in range(4):
            await client.request("GET", "https://dropped.example/x")

        assert client._HttpClient__destinations_omitted == 4  # type: ignore[attr-defined]
        spy.warning.assert_called_once()
        kwargs = spy.warning.call_args.kwargs
        assert kwargs["target"] == "forze_http:t1"
        assert kwargs["count"] == 1

    finally:
        await client.close()


async def test_later_target_overflow_warning_counts_only_its_own_drops(spy: MagicMock) -> None:
    client = await _open("forze_http:t1")

    try:
        await _fill_cap(client)
        await client.request("GET", "https://drop-t1.example/x")

        await client.initialize(
            transport_guard=TransportGuard(policy=TransportPolicy()),
            transport_target="http_service:t2",
        )
        await client.request("GET", "https://drop-t2.example/x")

        assert client._HttpClient__destinations_omitted == 2  # type: ignore[attr-defined]
        assert [call.kwargs["target"] for call in spy.warning.call_args_list] == [
            "forze_http:t1",
            "http_service:t2",
        ]
        assert [call.kwargs["count"] for call in spy.warning.call_args_list] == [1, 1]

    finally:
        await client.close()


async def test_adoption_with_prior_omissions_warns_only_its_own_truncations(
    spy: MagicMock,
) -> None:
    client = await _open()

    try:
        await _fill_cap(client)
        await client.request("GET", "https://drop-t1.example/x")

        destinations = client._HttpClient__destinations  # type: ignore[attr-defined]
        context = client._HttpClient__verify  # type: ignore[attr-defined]
        destinations.extend(
            (f"https://extra-{index}.example", "forze_http:t1", context) for index in range(2)
        )

        await client.initialize(
            transport_guard=TransportGuard(policy=TransportPolicy()),
            transport_target="http_service:t2",
        )

        assert client._HttpClient__destinations_omitted == 3  # type: ignore[attr-defined]
        assert [
            (call.kwargs["target"], call.kwargs["count"]) for call in spy.warning.call_args_list
        ] == [
            ("forze_http:t1", 1),
            ("http_service:t2", 2),
        ]

    finally:
        await client.close()


async def test_latch_resets_for_a_later_distinct_overflow(spy: MagicMock) -> None:
    client = await _open("forze_http:t1")

    try:
        await _fill_cap(client)
        await client.request("GET", "https://drop-t1.example/x")

        await client.initialize(
            transport_guard=TransportGuard(policy=TransportPolicy()),
            transport_target="http_service:t2",
        )
        await client.initialize(
            transport_guard=TransportGuard(policy=TransportPolicy()),
            transport_target="forze_http:t1",
        )
        await client.request("GET", "https://drop-t1-again.example/x")

        assert client._HttpClient__destinations_omitted == 2  # type: ignore[attr-defined]
        assert [
            (call.kwargs["target"], call.kwargs["count"]) for call in spy.warning.call_args_list
        ] == [
            ("forze_http:t1", 1),
            ("forze_http:t1", 1),
        ]

    finally:
        await client.close()


async def test_adoption_without_drops_does_not_warn(spy: MagicMock) -> None:
    client = await _open()

    try:
        destinations = client._HttpClient__destinations  # type: ignore[attr-defined]
        context = client._HttpClient__verify  # type: ignore[attr-defined]
        destinations.append(("https://a.example", "forze_http:t1", context))

        await client.initialize(
            transport_guard=TransportGuard(policy=TransportPolicy()),
            transport_target="http_service:s",
        )

        assert client._HttpClient__destinations_omitted == 0  # type: ignore[attr-defined]
        spy.warning.assert_not_called()

    finally:
        await client.close()


async def test_adoption_counts_duplicate_remap_drops_without_overflow(spy: MagicMock) -> None:
    client = await _open("forze_http:t1")

    try:
        destinations = client._HttpClient__destinations  # type: ignore[attr-defined]
        context = client._HttpClient__verify  # type: ignore[attr-defined]
        destinations.extend(
            [
                ("https://kept-one.example", "http_service:t2", context),
                ("https://kept-two.example", "http_service:t2", context),
                ("https://kept-one.example", "forze_http:t1", context),
                ("https://kept-two.example", "forze_http:t1", context),
                ("https://new.example", "forze_http:t1", context),
            ]
        )

        await client.initialize(
            transport_guard=TransportGuard(policy=TransportPolicy()),
            transport_target="http_service:t2",
        )

        assert client._HttpClient__destinations_omitted == 2  # type: ignore[attr-defined]
        assert client._HttpClient__destinations == [  # type: ignore[attr-defined]
            ("https://kept-one.example", "http_service:t2", context),
            ("https://kept-two.example", "http_service:t2", context),
            ("https://new.example", "http_service:t2", context),
        ]
        spy.warning.assert_called_once()
        kwargs = spy.warning.call_args.kwargs
        assert kwargs["target"] == "http_service:t2"
        assert kwargs["count"] == 2

    finally:
        await client.close()


async def test_adoption_warning_count_sums_truncations_and_duplicates(spy: MagicMock) -> None:
    client = await _open("forze_http:t1")

    try:
        destinations = client._HttpClient__destinations  # type: ignore[attr-defined]
        context = client._HttpClient__verify  # type: ignore[attr-defined]
        kept = [f"https://s{index}.example" for index in range(MAX_ORIGINS - 2)]
        destinations.extend((origin, "http_service:t2", context) for origin in kept)
        destinations.extend(
            [
                (kept[0], "forze_http:t1", context),  # duplicate
                (kept[1], "forze_http:t1", context),  # duplicate
                ("https://new-one.example", "forze_http:t1", context),
                ("https://new-two.example", "forze_http:t1", context),
                ("https://overflow-one.example", "forze_http:t1", context),  # truncation
                ("https://overflow-two.example", "forze_http:t1", context),  # truncation
            ]
        )

        await client.initialize(
            transport_guard=TransportGuard(policy=TransportPolicy()),
            transport_target="http_service:t2",
        )

        assert client._HttpClient__destinations_omitted == 4  # type: ignore[attr-defined]
        spy.warning.assert_called_once()
        kwargs = spy.warning.call_args.kwargs
        assert kwargs["target"] == "http_service:t2"
        assert kwargs["count"] == 4

    finally:
        await client.close()
