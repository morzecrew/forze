"""``HttpClient.initialize`` owns the transport it is given, even one it does not use."""

from __future__ import annotations

import httpx
import pytest

from forze_http.kernel.client import HttpClient

pytestmark = [pytest.mark.unit, pytest.mark.asyncio]


class _ClosingTransport(httpx.MockTransport):
    closed = False

    async def aclose(self) -> None:
        self.closed = True


def _ok(request: httpx.Request) -> httpx.Response:
    return httpx.Response(200, json={"via": request.url.host})


async def test_a_transport_given_to_an_open_client_is_closed() -> None:
    client = HttpClient()
    first, second = _ClosingTransport(_ok), _ClosingTransport(_ok)
    await client.initialize("http://first.test", transport=first)

    try:
        await client.initialize("http://second.test", transport=second)

        assert second.closed
        assert not first.closed
        assert (await client.request("GET", "/")).json() == {"via": "first.test"}

    finally:
        await client.close()


async def test_the_transport_an_open_client_holds_stays_open() -> None:
    client = HttpClient()
    transport = _ClosingTransport(_ok)
    await client.initialize("http://first.test", transport=transport)

    try:
        await client.initialize("http://first.test", transport=transport)

        assert not transport.closed
        assert (await client.request("GET", "/")).json() == {"via": "first.test"}

    finally:
        await client.close()


async def test_a_client_that_cannot_be_built_closes_its_transport() -> None:
    transport = _ClosingTransport(_ok)

    with pytest.raises(httpx.InvalidURL):
        await HttpClient().initialize("http://127.0.0.1:notaport", transport=transport)

    assert transport.closed
