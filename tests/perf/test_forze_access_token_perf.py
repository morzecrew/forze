"""What issuing and verifying an access token costs, classical suites beside ML-DSA.

Perf tier (``@pytest.mark.perf``): excluded from ``just test``; run via ``just perf``.

Verification runs on every authenticated request, on the event loop. What is measured, with
forze's full claim set:

- ``test_issue_benchmark``: ``issue_token`` under HS256, ES256, ML-DSA-65 and ML-DSA-87;
- ``test_verify_benchmark``: ``verify_token`` with the verify cache off, so each call parses
  the token and checks its signature and claims;
- ``test_invalid_signature_benchmark``: a flood of ES256 and ML-DSA-65 tokens whose signature
  does not verify;
- ``test_cache_hit_benchmark``: ``verify_token`` of a token verified a moment before.

p50, p95 and p99 are saved in each run's ``extra_info``; there is no threshold yet.

Run only these benchmarks::

    just perf tests/perf/test_forze_access_token_perf.py
"""

from __future__ import annotations

import statistics
from datetime import timedelta
from typing import Any
from uuid import uuid4

import pytest
from cryptography.hazmat.primitives.asymmetric import ec

from forze.application.contracts.authn import AuthnContext
from forze.base.crypto.mldsa import MlDsaSigningKey
from forze.base.exceptions import CoreException
from forze.base.primitives import utcnow
from forze_identity.authn.services import (
    AccessTokenConfig,
    AccessTokenService,
    Hs256Signer,
    LocalAsymmetricSigner,
    MlDsaSigner,
    SignerPort,
)

# ----------------------- #

_SUITES = ["HS256", "ES256", "ML-DSA-65", "ML-DSA-87"]


def _signer(suite: str) -> SignerPort:
    if suite == "HS256":
        return Hs256Signer(secret=b"s" * 32, kid="h1")

    if suite == "ES256":
        return LocalAsymmetricSigner(
            private_key=ec.generate_private_key(ec.SECP256R1()), algorithm="ES256", kid="e1"
        )

    return MlDsaSigner(signing_key=MlDsaSigningKey.generate(suite.lower()), kid="m1")  # type: ignore[arg-type]


def _service(suite: str, *, cached: bool) -> AccessTokenService:
    ttl = timedelta(seconds=30) if cached else timedelta(0)

    return AccessTokenService(signer=_signer(suite), config=AccessTokenConfig(verify_cache_ttl=ttl))


async def _token(service: AccessTokenService) -> str:
    return await service.issue_token(
        principal_id=uuid4(),
        tenant_id=uuid4(),
        session_id=uuid4(),
        family_id=uuid4(),
        epoch=1,
        context=AuthnContext(amr=frozenset({"pwd"}), auth_time=utcnow()),
    )


def _percentiles(benchmark: Any) -> None:
    cuts = statistics.quantiles(sorted(benchmark.stats.stats.data), n=100)
    benchmark.extra_info.update(
        {"p50_us": cuts[49] * 1e6, "p95_us": cuts[94] * 1e6, "p99_us": cuts[98] * 1e6}
    )


# ....................... #


@pytest.mark.perf
@pytest.mark.parametrize("suite", _SUITES)
async def test_issue_benchmark(async_benchmark: Any, benchmark: Any, suite: str) -> None:
    """Sign one access token. ML-DSA signing is hedged, so its time varies call to call."""

    service = _service(suite, cached=False)

    await async_benchmark(_token, service)
    _percentiles(benchmark)


@pytest.mark.perf
@pytest.mark.perf_gate
@pytest.mark.parametrize("suite", _SUITES)
async def test_verify_benchmark(async_benchmark: Any, benchmark: Any, suite: str) -> None:
    """Verify one access token with the cache off: the parse, the signature and the claims."""

    service = _service(suite, cached=False)
    token = await _token(service)

    async def verify() -> None:
        await service.verify_token(token)

    await async_benchmark(verify)
    _percentiles(benchmark)


@pytest.mark.perf
@pytest.mark.parametrize("suite", ["ES256", "ML-DSA-65"])
async def test_invalid_signature_benchmark(
    async_benchmark: Any, benchmark: Any, suite: str
) -> None:
    """Refuse a token whose signature does not verify; nothing is cached for it."""

    service = _service(suite, cached=True)
    token = await _token(service)
    signing_input, _, signature = token.rpartition(".")
    forged = f"{signing_input}.{'A' if signature[0] != 'A' else 'B'}{signature[1:]}"

    async def refuse() -> None:
        try:
            await service.verify_token(forged)

        except CoreException:
            return

        raise AssertionError("a forged token verified")

    await async_benchmark(refuse)
    _percentiles(benchmark)


@pytest.mark.perf
@pytest.mark.perf_gate
@pytest.mark.parametrize("suite", _SUITES)
async def test_cache_hit_benchmark(async_benchmark: Any, benchmark: Any, suite: str) -> None:
    """Verify a token verified a moment before: the size check, a hash and the time claims."""

    service = _service(suite, cached=True)
    token = await _token(service)
    await service.verify_token(token)

    async def verify() -> None:
        await service.verify_token(token)

    await async_benchmark(verify)
    _percentiles(benchmark)
