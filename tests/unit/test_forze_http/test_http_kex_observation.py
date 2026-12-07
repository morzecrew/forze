"""An HTTP client reports each new connection's key exchange to its guard's evidence, once per
connection, under the target of the service it reached, and forgets it when it closes."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import MagicMock

import attrs
import httpx
import pytest

from forze.application.contracts.transport import TransportGuard
from forze.base.primitives import FrozenTimeSource, bind_time_source
from forze_http.kernel.client import client as client_module
from forze_http.kernel.client.client import HttpClient

# ----------------------- #


@attrs.define
class _Tls:
    def version(self) -> str:
        return "TLSv1.3"

    def group(self) -> str:
        return "X25519MLKEM768"


class _Stream:
    """A connection as httpcore exposes it on a response."""

    def __init__(self, tls: Any) -> None:
        self.tls = tls

    def get_extra_info(self, name: str) -> Any:
        return self.tls if name == "ssl_object" else None


class _Slotted:
    """A stream of an injected transport that cannot be weakly referenced."""

    __slots__ = ()

    def get_extra_info(self, name: str) -> Any:
        return _Tls()


class _Unhashable:
    """A stream of an injected transport that can be weakly referenced but not hashed."""

    __hash__ = None  # type: ignore[assignment]

    def get_extra_info(self, name: str) -> Any:
        return _Tls()


def _transport(*streams: _Stream | None) -> httpx.MockTransport:
    queue = list(streams)

    def handle(request: httpx.Request) -> httpx.Response:
        stream = queue.pop(0) if queue else None
        extensions = {} if stream is None else {"network_stream": stream}

        return httpx.Response(200, json={}, extensions=extensions)

    return httpx.MockTransport(handle)


@pytest.fixture
def capable(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(client_module, "group_readable", lambda: True)


async def _opened(evidence: Any, *streams: _Stream | None) -> HttpClient:
    client = HttpClient()
    await client.initialize(
        "https://api.example.com",
        transport=_transport(*streams),
        transport_guard=TransportGuard(evidence=evidence),
        transport_target="test_pkg:api",
    )

    return client


# ....................... #


@pytest.mark.usefixtures("capable")
class TestTheObservation:
    async def test_a_new_connection_is_reported_once(self) -> None:
        evidence = MagicMock()
        first, second = _Stream(_Tls()), _Stream(_Tls())
        client = await _opened(evidence, first, first, second)

        for _ in range(3):
            await client.request("GET", "/v1/items")

        calls = evidence.observe.call_args_list

        assert [call.args[3] for call in calls] == [first.tls, second.tls]
        assert calls[0].args[:3] == ("test_pkg:api", id(client), ("api.example.com", 443))
        await client.aclose()

    async def test_a_connection_to_a_declared_service_reports_under_its_target(self) -> None:
        evidence = MagicMock()
        client = await _opened(evidence, _Stream(_Tls()))
        client.admit_service("https://billing.example.com:8443/v2", target="http_service:billing")

        await client.request("GET", "https://billing.example.com:8443/v2/invoices")

        assert evidence.observe.call_args.args[:3] == (
            "http_service:billing",
            id(client),
            ("billing.example.com", 8443),
        )
        await client.aclose()

    async def test_a_connection_two_targets_share_reaches_each_as_of_its_handshake(
        self,
    ) -> None:
        evidence = MagicMock()
        stream = _Stream(_Tls())
        client = await _opened(evidence, stream, stream, stream)
        client.admit_service("https://api.example.com/b", target="http_service:b")
        handshake = datetime(2026, 1, 1, tzinfo=UTC)
        clock = FrozenTimeSource(instant=handshake)

        with bind_time_source(clock):
            await client.request("GET", "/v1/items")
            clock.instant += timedelta(minutes=5)
            await client.request("GET", "https://api.example.com/b/items")
            await client.request("GET", "https://api.example.com/b/items")

        calls = evidence.observe.call_args_list

        assert [call.args[0] for call in calls] == ["test_pkg:api", "http_service:b"]
        assert [call.kwargs["at"] for call in calls] == [handshake, handshake]
        await client.aclose()

    async def test_a_connection_reaches_every_service_whose_base_contains_it(self) -> None:
        evidence = MagicMock()
        client = await _opened(evidence, _Stream(_Tls()))
        client.admit_service("https://billing.example.com/", target="http_service:all")
        client.admit_service("https://billing.example.com/b", target="http_service:b")

        await client.request("GET", "https://billing.example.com/b/invoices")

        assert [call.args[0] for call in evidence.observe.call_args_list] == [
            "http_service:all",
            "http_service:b",
        ]
        await client.aclose()

    async def test_a_response_with_no_tls_reports_nothing(self) -> None:
        evidence = MagicMock()
        client = await _opened(evidence, None, _Stream(None))

        await client.request("GET", "/")
        await client.request("GET", "/")

        evidence.observe.assert_not_called()
        await client.aclose()

    @pytest.mark.parametrize(
        "stream",
        [object(), _Slotted(), _Unhashable()],
        ids=["no-extra-info", "no-weakref", "unhashable"],
    )
    async def test_a_foreign_stream_is_skipped_without_failing_the_response(
        self, stream: Any
    ) -> None:
        evidence = MagicMock()
        client = HttpClient()
        transport = httpx.MockTransport(
            lambda request: httpx.Response(200, json={}, extensions={"network_stream": stream})
        )
        await client.initialize(
            "https://api.example.com",
            transport=transport,
            transport_guard=TransportGuard(evidence=evidence),
        )

        response = await client.request("GET", "/")

        assert response.status_code == 200
        evidence.observe.assert_not_called()
        await client.aclose()

    async def test_closing_forgets_what_its_connections_showed(self) -> None:
        evidence = MagicMock()
        client = await _opened(evidence, _Stream(_Tls()))
        await client.request("GET", "/")

        await client.aclose()

        evidence.forget.assert_called_once_with(id(client))

    async def test_a_guard_brought_later_takes_the_reports_over(self) -> None:
        old, new = MagicMock(), MagicMock()
        stream = _Stream(_Tls())
        client = await _opened(old, stream, stream)
        await client.request("GET", "/")

        await client.initialize(transport_guard=TransportGuard(evidence=new))
        await client.request("GET", "/")

        old.forget.assert_called_once_with(id(client))
        assert new.observe.call_count == 1
        await client.aclose()

    async def test_a_guard_brought_later_hears_an_open_connection_as_of_its_first_response(
        self,
    ) -> None:
        old, new = MagicMock(), MagicMock()
        stream = _Stream(_Tls())
        client = await _opened(old, stream, stream)
        first = datetime(2026, 1, 1, tzinfo=UTC)
        clock = FrozenTimeSource(instant=first)

        with bind_time_source(clock):
            await client.request("GET", "/")
            clock.instant += timedelta(minutes=5)
            await client.initialize(
                transport_guard=TransportGuard(evidence=new), transport_target="test_pkg:api"
            )
            await client.request("GET", "/")

        assert new.observe.call_args.kwargs["at"] == first
        await client.aclose()


class TestWhereNothingIsReported:
    async def test_a_runtime_that_cannot_read_the_group_adds_no_hook(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(client_module, "group_readable", lambda: False)
        evidence = MagicMock()
        client = await _opened(evidence, _Stream(_Tls()))

        await client.request("GET", "/")

        evidence.observe.assert_not_called()
        await client.aclose()

    @pytest.mark.usefixtures("capable")
    async def test_a_guard_without_evidence_adds_no_hook(self) -> None:
        client = await _opened(None, _Stream(_Tls()))

        await client.request("GET", "/")

        assert client._require_client().event_hooks["response"] == []
        await client.aclose()
