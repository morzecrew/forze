"""Adoption remaps destinations under a new target within the per-target cap without duplicates."""

from __future__ import annotations

from forze.application.contracts.transport import TransportGuard, TransportPolicy
from forze.application.contracts.transport.evidence import MAX_ORIGINS
from forze_http.kernel.client import HttpClient


async def test_adoption_remap_caps_and_deduplicates_destinations() -> None:
    client = HttpClient()
    await client.initialize(
        transport_guard=TransportGuard(),
        transport_target="forze_http:t1",
    )

    try:
        destinations = client._HttpClient__destinations  # type: ignore[attr-defined]
        context = client._HttpClient__verify  # type: ignore[attr-defined]
        existing = [f"https://s{index}.example" for index in range(MAX_ORIGINS - 2)]
        destinations.extend((origin, "http_service:s", context) for origin in existing)
        destinations.extend(
            [
                (existing[0], "forze_http:t1", context),
                ("https://new-one.example", "forze_http:t1", context),
                ("https://new-two.example", "forze_http:t1", context),
                ("https://overflow.example", "forze_http:t1", context),
            ]
        )

        await client.initialize(
            transport_guard=TransportGuard(policy=TransportPolicy()),
            transport_target="http_service:s",
        )

        assert client._HttpClient__destinations == [  # type: ignore[attr-defined]
            (origin, "http_service:s", context) for origin in existing
        ] + [
            ("https://new-one.example", "http_service:s", context),
            ("https://new-two.example", "http_service:s", context),
        ]

    finally:
        await client.close()
