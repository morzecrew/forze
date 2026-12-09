"""redis-py legs: the facts read from a URL and the options beside it, and where they are admitted."""

from __future__ import annotations

import ssl
from types import ModuleType
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from forze.application.contracts.transport import (
    CHAIN_OFF,
    FLOOR_BELOW,
    HOSTNAME_OFF,
    LOCAL_UNDECLARED,
    PLAINTEXT,
    UNDETERMINED,
    TlsFloor,
    TransportGuard,
    TransportPolicy,
)
from forze.base.exceptions import CoreException
from forze_redis.execution.lifecycle import redis_lifecycle_step
from forze_redis.kernel import transport
from forze_redis.kernel.client import RedisClient, RoutedRedisClient
from forze_redis.kernel.client import client as client_module
from forze_socketio import _redis_transport as backplane_transport

# ----------------------- #

_ENFORCING = TransportGuard(policy=TransportPolicy(enforce=True), production=True)
_PLAINTEXT = "redis://:pw-0b3e@cache-4410.example:6379/0"


@pytest.fixture(params=[transport, backplane_transport], ids=["redis", "backplane-copy"])
def reader(request: pytest.FixtureRequest) -> ModuleType:
    """The Redis package's reader and the Socket.IO backplane's copy of it."""

    return request.param


def _facts(reader: ModuleType, url: str, **options: Any) -> tuple[Any, ...]:
    derived = reader.leg(url, target="forze_redis:t", options=options)

    return (
        derived.channel,
        derived.encrypted,
        derived.verifies_chain,
        derived.verifies_hostname,
        derived.min_tls,
    )


class TestTheLeg:
    @pytest.mark.parametrize(
        ("url", "facts", "rules"),
        [
            ("redis://cache.example:6379/0", ("tcp", False, None, None, None), (PLAINTEXT,)),
            ("rediss://cache.example:6380/0", ("tcp", True, True, True, TlsFloor.TLS1_2), ()),
            (
                "rediss://cache.example/0?ssl_cert_reqs=none",
                ("tcp", True, False, False, TlsFloor.TLS1_2),
                (CHAIN_OFF, HOSTNAME_OFF),
            ),
            ("rediss://cache.example/0?ssl_cert_reqs=optional", ("tcp", True, True, True, TlsFloor.TLS1_2), ()),
            (
                "rediss://cache.example/0?ssl_check_hostname=false",
                ("tcp", True, True, False, TlsFloor.TLS1_2),
                (HOSTNAME_OFF,),
            ),
            (
                "rediss://cache.example/0?ssl_cert_reqs=sometimes",
                ("tcp", True, None, True, TlsFloor.TLS1_2),
                (UNDETERMINED,),
            ),
            (
                "rediss://cache.example/0?ssl_exclude_verify_flags=VERIFY_X509_STRICT",
                ("tcp", True, None, True, TlsFloor.TLS1_2),
                (UNDETERMINED,),
            ),
            (
                f"rediss://cache.example/0?ssl_min_version={int(ssl.TLSVersion.TLSv1)}",
                ("tcp", True, True, True, TlsFloor.TLS1_0),
                (FLOOR_BELOW,),
            ),
            (
                f"rediss://cache.example/0?ssl_min_version={int(ssl.TLSVersion.TLSv1_3)}",
                ("tcp", True, True, True, TlsFloor.TLS1_3),
                (),
            ),
            ("rediss://cache.example/0?ssl_min_version=5", ("tcp", True, True, True, None), (UNDETERMINED,)),
            ("redis://localhost:6379", ("loopback", False, None, None, None), ()),
            ("redis://", ("loopback", False, None, None, None), ()),
            ("unix:///run/redis.sock?db=1", ("unix", False, None, None, None), ()),
        ],
    )
    def test_facts_and_findings(
        self, reader: ModuleType, url: str, facts: tuple[Any, ...], rules: tuple[str, ...]
    ) -> None:
        assert _facts(reader, url) == facts
        assert TransportGuard().findings(reader.leg(url, target="forze_redis:t")) == rules

    def test_the_url_wins_over_the_options_beside_it(self, reader: ModuleType) -> None:
        url = "rediss://cache.example/0?ssl_check_hostname=false"

        assert _facts(reader, url, ssl_check_hostname=True)[3] is False
        floor = _facts(reader, "rediss://cache.example/0", ssl_min_version=ssl.TLSVersion.TLSv1_3)

        assert floor[4] is TlsFloor.TLS1_3

    @pytest.mark.parametrize("unset", [None, [], 0], ids=["none", "empty", "zero"])
    @pytest.mark.parametrize("name", ["ssl_include_verify_flags", "ssl_exclude_verify_flags"])
    def test_a_verify_flag_option_left_unset_leaves_the_chain_verified(
        self, reader: ModuleType, name: str, unset: Any
    ) -> None:
        url = "rediss://cache.example/0"

        assert _facts(reader, url, **{name: unset})[2] is True
        assert _facts(reader, url, **{name: [ssl.VERIFY_X509_STRICT]})[2] is None

    def test_a_local_plaintext_leg_needs_a_declaration_in_production(
        self, reader: ModuleType
    ) -> None:
        derived = reader.leg("unix:///run/redis.sock", target="forze_redis:t")

        assert TransportGuard(production=True).findings(derived) == (LOCAL_UNDECLARED,)

    def test_the_leg_carries_the_host_and_never_the_password(self, reader: ModuleType) -> None:
        derived = reader.leg(_PLAINTEXT, target="forze_redis:t")

        assert derived.host == "cache-4410.example"
        assert "pw-0b3e" not in repr(derived)

    @pytest.mark.parametrize(
        "url",
        ["http://:pw-77@cache.example", "rediss://:pw-77@cache.example/0?ssl_min_version=x"],
    )
    def test_a_url_that_does_not_parse_is_refused_without_its_text(
        self, reader: ModuleType, url: str
    ) -> None:
        with pytest.raises(CoreException) as caught:
            reader.leg(url, target="forze_redis:t")

        assert "pw-77" not in caught.value.summary
        assert caught.value.__suppress_context__


class TestTheFill:
    def test_a_ca_file_and_a_tls13_floor_fill_a_tls_url(self, reader: ModuleType) -> None:
        policy = TransportPolicy(ca_file="/etc/ca.pem", min_tls=TlsFloor.TLS1_3)

        assert reader.client_options("rediss://cache.example/0", policy) == {
            "ssl_ca_certs": "/etc/ca.pem",
            "ssl_min_version": ssl.TLSVersion.TLSv1_3,
        }

    @pytest.mark.parametrize(
        "url",
        [
            "redis://cache.example/0",
            "rediss://cache.example/0?ssl_ca_certs=/own.pem&ssl_min_version=771",
            "rediss://cache.example/0?ssl_ca_path=/own&ssl_min_version=771",
        ],
        ids=["plaintext", "own-ca", "own-ca-path"],
    )
    def test_nothing_is_filled_off_tls_or_where_the_url_sets_it(
        self, reader: ModuleType, url: str
    ) -> None:
        policy = TransportPolicy(ca_file="/etc/ca.pem", min_tls=TlsFloor.TLS1_3)

        assert reader.client_options(url, policy) == {}

    def test_without_a_request_nothing_is_filled(self, reader: ModuleType) -> None:
        assert reader.client_options("rediss://cache.example/0", TransportPolicy()) == {}


class TestWhereItIsAdmitted:
    async def test_a_refused_pool_is_never_built(self, monkeypatch: pytest.MonkeyPatch) -> None:
        built = MagicMock()
        monkeypatch.setattr(client_module.ConnectionPool, "from_url", built)

        with pytest.raises(CoreException) as caught:
            await RedisClient().initialize(_PLAINTEXT, transport_guard=_ENFORCING)

        assert caught.value.details == {"target": "forze_redis:RedisClient", "rules": [PLAINTEXT]}
        built.assert_not_called()

    async def test_the_pool_is_built_with_the_fills(self, monkeypatch: pytest.MonkeyPatch) -> None:
        built = MagicMock(side_effect=RuntimeError("stop before connecting"))
        monkeypatch.setattr(client_module.ConnectionPool, "from_url", built)
        guard = TransportGuard(policy=TransportPolicy(ca_file="/etc/ca.pem"))

        with pytest.raises(RuntimeError):
            await RedisClient().initialize("rediss://cache.example/0", transport_guard=guard)

        assert built.call_args.kwargs["ssl_ca_certs"] == "/etc/ca.pem"

    async def test_the_step_judges_under_its_own_name(self) -> None:
        step = redis_lifecycle_step("sessions", dsn=_PLAINTEXT)
        client = RedisClient()
        ctx = MagicMock()
        ctx.deps.exists.return_value = True
        ctx.deps.provide.side_effect = lambda key: _ENFORCING if key.name == "transport.guard" else client

        with pytest.raises(CoreException) as caught:
            await step.startup(ctx)

        assert caught.value.details["target"] == "forze_redis:sessions"

    def test_a_tenant_url_is_its_own_leg_with_its_fills(self) -> None:
        routed = RoutedRedisClient(
            secrets=MagicMock(),
            secret_ref_for_tenant={},
            tenant_provider=lambda: None,
            transport_guard=TransportGuard(policy=TransportPolicy(min_tls=TlsFloor.TLS1_3)),
        )

        derived = routed.transport_leg("rediss://tenant-cache.example/0")

        assert derived.target == "forze_redis:RoutedRedisClient"
        assert derived.min_tls is TlsFloor.TLS1_3
        assert TransportGuard().findings(routed.transport_leg(_PLAINTEXT)) == (PLAINTEXT,)


# ....................... #


async def test_a_later_guard_judges_an_open_client_s_leg(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(client_module.ConnectionPool, "from_url", MagicMock())
    redis = MagicMock()
    redis.return_value.ping = AsyncMock()
    monkeypatch.setattr(client_module, "Redis", redis)
    client = RedisClient()
    await client.initialize(_PLAINTEXT)

    with pytest.raises(CoreException) as caught:
        await client.initialize(_PLAINTEXT, transport_guard=_ENFORCING, transport_target="forze_redis:r")

    assert caught.value.details == {"target": "forze_redis:r", "rules": [PLAINTEXT]}
    assert redis.call_count == 1
