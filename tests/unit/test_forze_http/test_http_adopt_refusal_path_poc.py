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
_LONG_PATH = "a" * 9000
_LONG_QUERY = "q=" + "a" * 9000
_STAGE_AMBIGUOUS_PATHS = [
    "/svc/%252e%252e/item",
    "/svc/%2e%2e/item",
    "/svc/%25252e%25252e/item",
    "/svc/..%3Fid/item",
    "/svc/%2e%2e%3Fid/item",
    "/svc%3F/other",
    "/svc/..%2Fitem",
    "/x/../svc/resource",
]
_ORIGINS = [
    "http://example.com",
    "http://EXAMPLE.COM",
    "http://example.com.",
    "http://example.com..",
    "http://%65xample.com",
    "http://%45XAMPLE%2Ecom",
    "http://example%2Ecom",
    "http://%2565xample.com",
    "http://example.com:80",
    "http://example.com:080",
    "http://example.com:",
]
_IPV6_ORIGINS = [
    "http://[::1]",
    "http://[0:0::1]",
    "http://[0:0:0:0:0:0:0:1]",
    "http://[::1%25eth0]",
    "http://[::1%2525eth0]",
    "http://[::1%25ETH0]:80",
]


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


@pytest.mark.parametrize(
    ("service_url", "origins"),
    [
        ("http://example.com/svc", _ORIGINS),
        ("http://[::1]/svc", _IPV6_ORIGINS),
    ],
    ids=["host-aliases", "ipv6-zone-ids"],
)
async def test_the_dot_segment_and_encoding_matrix_never_bypasses_a_refused_service(
    service_url: str, origins: list[str]
) -> None:
    sent: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        sent.append(str(request.url))

        return httpx.Response(200, request=request)

    client = HttpClient()
    await client.initialize()
    client.admit_service(service_url, target="http_service:svc")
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

        paths = [*_variant_paths("svc"), *_STAGE_AMBIGUOUS_PATHS]

        for origin, path in product(origins, paths):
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


@pytest.mark.parametrize(
    ("service_url", "path"),
    [
        ("http://example.com/svc", "/svc/%252e%252e/item"),
        ("http://example.com/svc", "/svc/%2e%2e/item"),
        ("http://example.com/private", "/private/..%3Fid/item"),
    ],
)
async def test_multi_stage_decoding_cannot_escape_a_refused_service(
    service_url: str, path: str
) -> None:
    sent: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        sent.append(str(request.url))

        return httpx.Response(200, request=request)

    client = HttpClient()
    await client.initialize()
    client.admit_service(service_url, target="http_service:svc")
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


@pytest.mark.timeout(5)
async def test_an_overlong_or_deep_percent_decode_fails_closed_without_hanging() -> None:
    chain = "%" + "25" * 100 + "41"
    huge = "%" + "25" * 10000 + "41"

    assert _is_under_refusal(f"http://example.com/{chain}/svc", "http://example.com/svc") is True
    assert _is_under_refusal(f"http://{chain}.com/svc", "http://example.com/svc") is True
    assert _is_under_refusal(f"http://example.com/{'a' * 9000}", "http://example.com/svc") is True
    assert _is_under_refusal(f"http://example.com/{huge}/svc", "http://example.com/svc") is True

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

        for chain_value in (chain, huge):
            with pytest.raises(CoreException) as caught:
                await client.request("GET", f"http://example.com/{chain_value}/svc")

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

        for origin, path in product(_ORIGINS, paths):
            response = await client.request("GET", f"{origin}{path}")

            assert response.status_code == 200

        assert len(sent) == len(_ORIGINS) * len(paths)

    finally:
        await client.close()


@pytest.mark.parametrize(
    "target",
    [
        "http://example.com./svc/resource",
        "http://example.com../svc/resource",
        "http://%65xample.com/svc/resource",
        "http://%45XAMPLE%2Ecom/svc/resource",
        "http://%2565xample.com/svc/resource",
        "http://example%2Ecom/svc/resource",
        "http://EXAMPLE.COM/svc/resource",
        "http://example.com:80/svc/resource",
        "http://example.com:080/svc/resource",
        "http://example.com:/svc/resource",
    ],
)
async def test_origin_aliases_are_refused_under_a_non_root_base(target: str) -> None:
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
            await client.request("GET", target)

        assert caught.value.code == TRANSPORT_REFUSED
        assert caught.value.details == {"target": "http_service:svc", "rules": [PLAINTEXT]}
        assert sent == []

    finally:
        await client.close()


@pytest.mark.parametrize(
    ("service_url", "target"),
    [
        ("http://xn--exmple-cua.com/svc", "http://exämple.com/svc/resource"),
        ("http://exämple.com/svc", "http://xn--exmple-cua.com/svc/resource"),
        ("http://example.com/svc", "http://example.com。/svc/resource"),
        ("http://[::1]/svc", "http://[0:0::1]/svc/resource"),
        ("http://[::1]/svc", "http://[0:0:0:0:0:0:0:1]/svc/resource"),
        ("http://127.0.0.1/svc", "http://2130706433/svc/resource"),
        ("http://127.0.0.1/svc", "http://0x7f000001/svc/resource"),
        ("http://127.0.0.1/svc", "http://127.1/svc/resource"),
        ("http://127.0.0.1/svc", "http://0x7f.0.0.1/svc/resource"),
        ("http://127.0.0.1/svc", "http://017700000001/svc/resource"),
        ("http://127.0.0.1/svc", "http://127.0.0.1./svc/resource"),
        ("http://127.0.0.1/svc", "http://[::ffff:127.0.0.1]/svc/resource"),
        ("http://[::1]/svc", "http://[::1%25eth0]/svc/resource"),
        ("http://[::1%25eth0]/svc", "http://[::1]/svc/resource"),
        ("http://[::1]/svc", "http://[::1%2525eth0]/svc/resource"),
        ("http://[::1%25eth0]/svc", "http://[::1%2525eth0]/svc/resource"),
        ("http://[::1]/svc", "http://[::1%25ETH0]:80/svc/resource"),
        ("http://[::1]/svc", "http://[::1%25]/svc/resource"),
        ("http://127.0.0.1/svc", "http://[::ffff:127.0.0.1%25eth0]/svc/resource"),
        ("http://[fe80::1]/svc", "http://[fe80::1%25eth0]/svc/resource"),
    ],
)
async def test_idn_and_ip_aliases_are_refused(service_url: str, target: str) -> None:
    sent: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        sent.append(str(request.url))

        return httpx.Response(200, request=request)

    client = HttpClient()
    await client.initialize()
    client.admit_service(service_url, target="http_service:svc")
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
            await client.request("GET", target)

        assert caught.value.code == TRANSPORT_REFUSED
        assert sent == []

    finally:
        await client.close()


@pytest.mark.parametrize(
    "target",
    [
        "http://other.example/svc/resource",
        "http://other.example./svc/resource",
        "http://example.com.evil/svc/resource",
        "http://example.com./other/resource",
        "http://%65xample.com/other/resource",
        "http://example.com:8080/svc/resource",
        "https://example.com/svc/resource",
        "http://example.com./svc2/resource",
        "http://example.com/other?next=/svc",
        "http://example.com/other#/svc",
        "http://[::2%25eth0]/svc/resource",
    ],
)
async def test_origin_aliases_leave_other_services_serving(target: str) -> None:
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

        response = await client.request("GET", target)

        assert response.status_code == 200
        assert len(sent) == 1

    finally:
        await client.close()


@pytest.mark.parametrize(
    ("service_url", "target", "refused"),
    [
        ("http://example.com/svc", f"http://other.example/svc/resource?{_LONG_QUERY}", False),
        ("http://example.com/svc", f"http://other.example/svc/{_LONG_PATH}", False),
        ("http://example.com/svc", f"http://example.com/other?{_LONG_QUERY}", False),
        (
            "http://example.com/svc",
            "http://example.com/other?q=" + "%" + "25" * 100 + "41",
            False,
        ),
        ("http://example.com/svc", f"http://example.com/svc/resource?{_LONG_QUERY}", True),
        ("http://example.com/svc", f"http://example.com/svc/{_LONG_PATH}", True),
        ("http://[::1]/svc", f"http://[::1]/svc/{_LONG_PATH}", True),
        ("http://[::1]/svc", f"http://[::2]/svc/{_LONG_PATH}", False),
    ],
    ids=[
        "unrelated-host-long-query",
        "unrelated-host-long-path",
        "sibling-long-query",
        "sibling-deep-query",
        "refused-path-long-query",
        "same-origin-long-path",
        "ipv6-same-origin-long-path",
        "ipv6-unrelated-long-path",
    ],
)
async def test_long_inputs_and_queries_are_judged_after_origin_matching(
    service_url: str, target: str, refused: bool
) -> None:
    sent: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        sent.append(str(request.url))

        return httpx.Response(200, request=request)

    client = HttpClient()
    await client.initialize()
    client.admit_service(service_url, target="http_service:svc")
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

        if refused:
            with pytest.raises(CoreException) as caught:
                await client.request("GET", target)

            assert caught.value.code == TRANSPORT_REFUSED
            assert sent == []
        else:
            response = await client.request("GET", target)

            assert response.status_code == 200
            assert len(sent) == 1

    finally:
        await client.close()


@pytest.mark.parametrize(
    ("target", "base", "refused"),
    [
        ("HTTP://example.com/svc/x", "http://example.com/svc", True),
        ("HTTPS://example.com/svc/x", "http://example.com/svc", False),
        ("http://EXAMPLE.COM/svc/x", "http://example.com/svc", True),
        ("http://example.com:80/svc/x", "http://example.com/svc", True),
        ("http://example.com:080/svc/x", "http://example.com/svc", True),
        ("http://example.com:/svc/x", "http://example.com/svc", True),
        ("http://example.com/svc/x", "http://example.com:80/svc", True),
        ("https://example.com:443/svc/x", "https://example.com/svc", True),
        ("http://example.com:8080/svc/x", "http://example.com/svc", False),
        ("http://example.com:0/svc/x", "http://example.com/svc", False),
        ("http://example.com:bad/svc/x", "http://example.com/svc", True),
        ("http://example.com:65536/svc/x", "http://example.com/svc", True),
        ("http://example.com/svc/x?q=1", "http://example.com/svc", True),
        ("http://example.com/svc/x#f", "http://example.com/svc", True),
        ("http://example.com/other?q=/svc", "http://example.com/svc", False),
        ("http://example.com/other#/svc", "http://example.com/svc", False),
        ("http://example.com/svc%3Fv/x", "http://example.com/svc", True),
        ("http://example.com/svc%23v/x", "http://example.com/svc", True),
        ("http://example.com/other%3Fsvc", "http://example.com/svc", True),
        ("http://example.com/svc%00/x", "http://example.com/svc", True),
        ("http://example.com/svc%0a/x", "http://example.com/svc", True),
        ("http://user@example.com/other", "http://example.com/svc", True),
        ("http://%75ser@example.com/other", "http://example.com/svc", True),
        ("http://example.com\\evil/svc/x", "http://example.com/svc", True),
        ("http://example.com%2Fevil/svc/x", "http://example.com/svc", True),
        ("http://example.com%40evil/svc/x", "http://example.com/svc", True),
        ("http://example.com../svc/x", "http://example.com/svc", True),
        ("http://exämple.com/svc/x", "http://xn--exmple-cua.com/svc", True),
        ("http://0177.0.0.1/svc/x", "http://127.0.0.1/svc", True),
        ("http://017700000001/svc/x", "http://127.0.0.1/svc", True),
        ("http://0x7f.0.0.1/svc/x", "http://127.0.0.1/svc", True),
        ("http://127.0.0.1./svc/x", "http://127.0.0.1/svc", True),
        ("http://[::ffff:127.0.0.1]/svc/x", "http://127.0.0.1/svc", True),
        ("http://example.com/svc/x", "http://example.com./svc", True),
        ("http://example.com/svc/x", "http://%65xample.com/svc", True),
        ("http://[::1]/svc/x", "http://[0:0::1]/svc", True),
        ("http://example.com/svc%ff/x", "http://example.com/svc", True),
        ("http://example%FF.com/svc/x", "http://example.com/svc", True),
        ("http://%2e/svc/x", "http://example.com/svc", True),
        ("http://example.com%3A80/svc/x", "http://example.com/svc", True),
        ("http://999999999999/svc/x", "http://example.com/svc", False),
        ("http://1.2.3.4.5/svc/x", "http://example.com/svc", False),
        ("http://0/svc/x", "http://0.0.0.0/svc", True),
        ("http://example.com/svc/x", "http://user@example.com/svc", True),
        ("http://[::1%25eth0]/svc/x", "http://[::1]/svc", True),
        ("http://[::1]/svc/x", "http://[::1%25eth0]/svc", True),
        ("http://[::1%2525eth0]/svc/x", "http://[::1]/svc", True),
        ("http://[::1%25ETH0]:80/svc/x", "http://[::1]/svc", True),
        ("http://[::1%250]/svc/x", "http://[::1]/svc", True),
        ("http://[::ffff:127.0.0.1%25eth0]/svc/x", "http://127.0.0.1/svc", True),
        ("http://[fe80::1%25eth0]/svc/x", "http://[fe80::1]/svc", True),
        ("http://[::2%25eth0]/svc/x", "http://[::1]/svc", False),
        ("http://[::1%25eth0]/svc/x", "http://[::1%25lo]/svc", True),
        ("http://example.com%2E/svc/x", "http://example.com/svc", True),
        ("http://%65xample.com./svc/x", "http://example.com/svc", True),
        ("http://example。com/svc/x", "http://example.com/svc", True),
        ("http://@example.com/other", "http://example.com/svc", True),
        ("http://example.com/svc/x", "HTTP://example.com/svc", True),
        ("http://example.com/svc/x", "http://example.com/s%76c", True),
        ("http://example.com/svc/x", "http://example.com/x/../svc", True),
        ("http://example.com/svc/x", "http://example.com:080/svc", True),
        ("http://example.com./svc/x", "http://EXAMPLE.COM/svc", True),
        ("http://example.com/svc/x", "http://example.com/svc%3Fv", True),
        ("http://example.com/svc/../other", "http://example.com/svc", True),
        ("http://example.com/svc/%2e%2e/other", "http://example.com/svc", True),
        ("http://example.com/x/../svc/other", "http://example.com/svc", True),
        ("http://example.com/other/..%3Fsvc", "http://example.com/svc", True),
        ("http://example.com/svc/x", "http://example.com/svc%ff", True),
    ],
)
def test_refusal_origin_and_path_normalization_audit(target: str, base: str, refused: bool) -> None:
    assert _is_under_refusal(target, base) is refused
