"""Proof that path tricks an admission check skips cannot bypass a refused service."""

from __future__ import annotations

from itertools import product

import httpx
import pytest

from forze.application.contracts.transport import (
    PLAINTEXT,
    TRANSPORT_REFUSED,
    TransportGuard,
    TransportPolicy,
)
from forze.base.exceptions import CoreException
from forze_http.kernel.client.client import HttpClient, _is_under_refusal


def test_an_unparseable_url_is_held_by_a_refusal() -> None:
    assert _is_under_refusal("http://[::1", "http://a.example") is True


async def test_a_userinfo_url_is_held_by_a_refusal() -> None:
    assert (
        _is_under_refusal("http://user:secret@example.com/other", "http://example.com/svc") is True
    )
    sent: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        sent.append(str(request.url))

        return httpx.Response(200, request=request)

    client = HttpClient()
    await client.initialize()
    client.admit_service("http://example.com/svc", target="http_service:svc")
    client._require_client()._transport = httpx.MockTransport(handler)

    try:
        with pytest.raises(CoreException):
            client.admit_service(
                "https://b.example",
                target="http_service:b",
                transport_guard=TransportGuard(
                    policy=TransportPolicy(enforce=True), production=True
                ),
            )

        with pytest.raises(CoreException) as caught:
            await client.request("GET", "http://user:secret@example.com/svc/resource")

        assert caught.value.code == TRANSPORT_REFUSED
        assert sent == []

    finally:
        await client.close()


@pytest.mark.parametrize("path", ["resource;v=1", "%25resource"])
async def test_a_refused_service_is_not_bypassed_by_an_unsafe_admission_path(
    path: str,
) -> None:
    sent: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        sent.append(str(request.url))

        return httpx.Response(200, request=request)

    client = HttpClient()
    await client.initialize()
    client.admit_service("http://a.example", target="http_service:a")
    client._require_client()._transport = httpx.MockTransport(handler)
    enforcing = TransportGuard(policy=TransportPolicy(enforce=True), production=True)

    try:
        with pytest.raises(CoreException):
            client.admit_service(
                "https://b.example",
                target="http_service:b",
                transport_guard=enforcing,
            )

        with pytest.raises(CoreException) as caught:
            await client.request("GET", f"http://a.example/{path}")

        assert caught.value.code == TRANSPORT_REFUSED
        assert caught.value.details == {"target": "http_service:a", "rules": [PLAINTEXT]}
        assert sent == []

    finally:
        await client.close()


@pytest.mark.parametrize(
    ("service_url", "path"),
    [
        ("http://example.com/svc", "svc;v=1/resource"),
        ("http://example.com/svc", "svc%3Bv=1/resource"),
        ("http://example.com/svc", "svc%253Bv=1/resource"),
        ("http://example.com/svc", "svc%3bv=1/resource"),
        ("http://example.com/svc", "svc/%25resource"),
        ("http://example.com/svc", "svc;v=1/%25resource"),
        ("http://example.com/svc", "svc%3Bv=1/%25resource"),
        ("http://example.com/svc;v=1", "svc/resource"),
        ("http://example.com/svc%3Bv=1", "svc/resource"),
        ("http://example.com/svc%253Bv=1", "svc/resource"),
    ],
)
async def test_service_segment_parameters_do_not_bypass_a_refused_service(
    service_url: str, path: str
) -> None:
    sent: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        sent.append(str(request.url))

        return httpx.Response(200, request=request)

    client = HttpClient()
    await client.initialize()
    client.admit_service(service_url, target="http_service:a")
    client._require_client()._transport = httpx.MockTransport(handler)
    enforcing = TransportGuard(policy=TransportPolicy(enforce=True), production=True)

    try:
        with pytest.raises(CoreException):
            client.admit_service(
                "https://b.example",
                target="http_service:b",
                transport_guard=enforcing,
            )

        with pytest.raises(CoreException) as caught:
            await client.request("GET", f"http://example.com/{path}")

        assert caught.value.code == TRANSPORT_REFUSED
        assert caught.value.details == {"target": "http_service:a", "rules": [PLAINTEXT]}
        assert sent == []

    finally:
        await client.close()


async def test_a_non_refused_service_with_path_parameters_still_serves() -> None:
    sent: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        sent.append(str(request.url))

        return httpx.Response(200, request=request)

    client = HttpClient()
    await client.initialize()
    client.admit_service("http://example.com/svc", target="http_service:a")
    client._require_client()._transport = httpx.MockTransport(handler)

    try:
        response = await client.request("GET", "http://example.com/svc;v=1/resource")

        assert response.status_code == 200
        assert sent == ["http://example.com/svc;v=1/resource"]

    finally:
        await client.close()


_PREFIXES = [
    "",
    ".",
    "%2e",
    "%2E",
    "..",
    "%2e%2e",
    "%2E%2E",
    "%252e%252e",
    "x/..",
    "x/%2e%2e",
    "x/%2E%2E",
    "x/..;v=1",
    "x/..;x",
    "x/%2e%2e%3Bv=1",
    "x/%252e%252e",
    "x/%25252e%25252e",
    "x/./..",
    "x//%2e%2e",
    "x%2F..",
    "x%5C..",
]
_SVC_VARIANTS = [
    "svc",
    "s%76c",
    "svc;v=1",
    "svc%3Bv=1",
    "svc%3bv=1",
    "svc%253Bv=1",
    "svc%25253Bv=1",
    "svc%25253b=v1",
    "svc;%2e%2e",
    "//svc",
]
_SUFFIXES = ["", "resource", "resource;v=1", "%25resource", "resource%2Fchild", "resource//"]
_ORIGINS = ["http://example.com", "http://EXAMPLE.COM"]


def _variant_paths(base_segment: str) -> list[str]:
    variants = [
        base_segment,
        f"{base_segment[0]}%{ord(base_segment[1]):02x}{base_segment[2:]}",
        f"{base_segment};v=1",
        f"{base_segment}%3Bv=1",
        f"{base_segment}%3bv=1",
        f"{base_segment}%253Bv=1",
        f"{base_segment}%25253Bv=1",
        f"{base_segment}%25253b=v1",
        f"{base_segment};%2e%2e",
        f"//{base_segment}",
    ]

    return [
        "/" + "/".join(part for part in (prefix, seg, suffix) if part)
        for prefix, seg, suffix in product(_PREFIXES, variants, _SUFFIXES)
    ]


async def test_the_dot_segment_and_encoding_matrix_never_bypasses_a_refused_service() -> None:
    sent: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        sent.append(str(request.url))

        return httpx.Response(200, request=request)

    client = HttpClient()
    await client.initialize()
    client.admit_service("http://example.com/svc", target="http_service:svc")
    client._require_client()._transport = httpx.MockTransport(handler)

    try:
        with pytest.raises(CoreException):
            client.admit_service(
                "https://b.example",
                target="http_service:b",
                transport_guard=TransportGuard(
                    policy=TransportPolicy(enforce=True), production=True
                ),
            )

        paths = _variant_paths("svc")

        for origin, path in product(_ORIGINS, paths):
            with pytest.raises(CoreException) as caught:
                await client.request("GET", f"{origin}{path}")

            assert caught.value.code == TRANSPORT_REFUSED

        assert sent == []

    finally:
        await client.close()


@pytest.mark.parametrize(
    "path",
    [
        "/%2e%2e/svc/resource",
        "/x/..;x/svc/resource",
        "/x/%2e%2e/svc/resource",
        "/%2e/svc/resource",
    ],
)
async def test_the_cited_dot_segment_inputs_are_refused(path: str) -> None:
    sent: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        sent.append(str(request.url))

        return httpx.Response(200, request=request)

    client = HttpClient()
    await client.initialize()
    client.admit_service("http://example.com/svc", target="http_service:svc")
    client._require_client()._transport = httpx.MockTransport(handler)

    try:
        with pytest.raises(CoreException):
            client.admit_service(
                "https://b.example",
                target="http_service:b",
                transport_guard=TransportGuard(
                    policy=TransportPolicy(enforce=True), production=True
                ),
            )

        with pytest.raises(CoreException) as caught:
            await client.request("GET", f"http://example.com{path}")

        assert caught.value.code == TRANSPORT_REFUSED
        assert sent == []

    finally:
        await client.close()


async def test_the_same_path_matrix_on_a_sibling_service_still_serves() -> None:
    sent: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        sent.append(str(request.url))

        return httpx.Response(200, request=request)

    client = HttpClient()
    await client.initialize()
    client.admit_service("https://example.com/other", target="http_service:other")
    client.admit_service("http://example.com/svc", target="http_service:svc")
    client._require_client()._transport = httpx.MockTransport(handler)

    try:
        with pytest.raises(CoreException) as refused:
            client.admit_service(
                "https://example.com/trigger",
                target="http_service:trigger",
                transport_guard=TransportGuard(
                    policy=TransportPolicy(enforce=True), production=True
                ),
            )

        assert refused.value.details == {"target": "http_service:svc", "rules": [PLAINTEXT]}

        paths = _variant_paths("other")

        for path in paths:
            response = await client.request("GET", f"http://example.com{path}")

            assert response.status_code == 200

        assert len(sent) == len(paths)

    finally:
        await client.close()
