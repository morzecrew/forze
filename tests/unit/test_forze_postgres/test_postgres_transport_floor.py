"""libpq legs: the facts read from a connection string and PG* variables, and where they are admitted."""

from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from psycopg import pq

from forze.application.contracts.secrets import PendingCredential, SecretRef, SecretVersion
from forze.application.contracts.transport import (
    CHAIN_OFF,
    FLOOR_BELOW,
    HOSTNAME_OFF,
    PLAINTEXT,
    TRANSPORT_REFUSED,
    UNDETERMINED,
    LocalLeg,
    TlsFloor,
    TransportGuard,
    TransportPolicy,
)
from forze.application.contracts.transport import guard as guard_module
from forze.application.execution import DepsRegistry, ExecutionRuntime
from forze.base.exceptions import CoreException
from forze_kits.integrations.durable import (
    DurableFunctionRegistry,
    DurableFunctionRunner,
    durable_recovery_background_lifecycle_step,
)
from forze_mock import MockDepsModule, MockState
from forze_postgres.adapters.durable.wakes import PostgresDurableRunWakes
from forze_postgres.adapters.rotation_target import PostgresRotationTarget
from forze_postgres.execution.lifecycle.pool import postgres_lifecycle_step
from forze_postgres.kernel import transport
from forze_postgres.kernel.client import PostgresClient, RoutedPostgresClient
from forze_postgres.kernel.client import client as client_module

# ----------------------- #

_PG_ENV = (
    "PGHOST",
    "PGHOSTADDR",
    "PGSSLMODE",
    "PGSSLROOTCERT",
    "PGSSLMINPROTOCOLVERSION",
    "PGSERVICE",
    "PGSERVICEFILE",
    "PGGSSENCMODE",
)


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in _PG_ENV:
        monkeypatch.delenv(name, raising=False)

    # A build whose libpq does not try GSSAPI unless asked, as psycopg's binary one.
    monkeypatch.setattr(transport, "_default_gssencmode", lambda: "disable")


@pytest.fixture
def spy(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    logger = MagicMock()
    monkeypatch.setattr(guard_module, "logger", logger)

    return logger


_ENFORCING = TransportGuard(policy=TransportPolicy(enforce=True), production=True)
_PLAINTEXT = "postgresql://app:pw-5e1d@db-8812.example/app?sslmode=disable"


def _facts(dsn: str) -> tuple[Any, ...]:
    derived = transport.leg(dsn, target="forze_postgres:t")

    return (
        derived.channel,
        derived.encrypted,
        derived.verifies_chain,
        derived.verifies_hostname,
        derived.min_tls,
    )


# ....................... #


class TestTheLeg:
    @pytest.mark.parametrize(
        ("dsn", "env", "facts", "rules"),
        [
            (
                "postgresql://u@db.example/x",
                {},
                ("tcp", None, False, False, TlsFloor.TLS1_2),
                (CHAIN_OFF, HOSTNAME_OFF, UNDETERMINED),
            ),
            ("host=db.example sslmode=disable", {}, ("tcp", False, None, None, None), (PLAINTEXT,)),
            (
                "host=db.example sslmode=require",
                {},
                ("tcp", True, None, False, TlsFloor.TLS1_2),
                (HOSTNAME_OFF, UNDETERMINED),
            ),
            (
                "host=db.example sslmode=verify-ca",
                {},
                ("tcp", True, True, False, TlsFloor.TLS1_2),
                (HOSTNAME_OFF,),
            ),
            ("host=db.example sslmode=verify-full", {}, ("tcp", True, True, True, TlsFloor.TLS1_2), ()),
            (
                "host=db.example sslmode=verify-full ssl_min_protocol_version=TLSv1",
                {},
                ("tcp", True, True, True, TlsFloor.TLS1_0),
                (FLOOR_BELOW,),
            ),
            (
                "host=db.example",
                {"PGSSLMODE": "verify-full", "PGSSLMINPROTOCOLVERSION": "TLSv1.3"},
                ("tcp", True, True, True, TlsFloor.TLS1_3),
                (),
            ),
            (
                "host=db.example sslmode=disable",
                {"PGSSLMODE": "verify-full"},
                ("tcp", False, None, None, None),
                (PLAINTEXT,),
            ),
            ("dbname=app", {"PGHOST": "db.example", "PGSSLMODE": "verify-full"}, ("tcp", True, True, True, TlsFloor.TLS1_2), ()),
            ("host=/var/run/postgresql sslmode=verify-full", {}, ("unix", False, None, None, None), ()),
            ("dbname=app", {}, ("unix", False, None, None, None), ()),
            ("host=@pg sslmode=disable", {}, ("unix", False, None, None, None), ()),
            ("host=localhost sslmode=disable", {}, ("loopback", False, None, None, None), ()),
            (
                "host=db.example hostaddr=127.0.0.1 sslmode=verify-full",
                {},
                ("loopback", True, True, True, TlsFloor.TLS1_2),
                (),
            ),
            ("host=/tmp,db.example sslmode=disable", {}, ("tcp", False, None, None, None), (PLAINTEXT,)),
            ("host=db.example sslmode=bogus", {}, ("tcp", None, None, None, TlsFloor.TLS1_2), (UNDETERMINED,)),
            ("host=db.example service=prod", {}, ("tcp", None, None, None, None), (UNDETERMINED,)),
            ("dbname=app", {"PGSERVICE": "prod"}, ("tcp", None, None, None, None), (UNDETERMINED,)),
            (
                "host=db.example sslmode=verify-full service=prod",
                {},
                ("tcp", None, True, True, None),
                (UNDETERMINED,),
            ),
        ],
    )
    def test_facts_and_findings(
        self,
        dsn: str,
        env: dict[str, str],
        facts: tuple[Any, ...],
        rules: tuple[str, ...],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        for name, value in env.items():
            monkeypatch.setenv(name, value)

        assert _facts(dsn) == facts
        assert TransportGuard().findings(transport.leg(dsn, target="forze_postgres:t")) == rules

    @pytest.mark.parametrize(
        ("dsn", "env", "facts", "rules"),
        [
            (
                "host=sidecar,db.example hostaddr=127.0.0.1, sslmode=disable",
                {},
                ("tcp", False, None, None, None),
                (PLAINTEXT,),
            ),
            (
                "host=db.example hostaddr='' sslmode=disable",
                {"PGHOSTADDR": "127.0.0.1"},
                ("tcp", False, None, None, None),
                (PLAINTEXT,),
            ),
            ("host='' sslmode=disable", {"PGHOST": "db.example"}, ("unix", False, None, None, None), ()),
            ("host=/tmp,db.example sslmode=verify-full", {}, ("tcp", False, None, None, None), (PLAINTEXT,)),
            ("host=,db.example sslmode=verify-full", {}, ("tcp", False, None, None, None), (PLAINTEXT,)),
            (
                "host=db.example,db2.example hostaddr=10.0.0.1,127.0.0.1 sslmode=verify-full",
                {},
                ("tcp", True, True, True, TlsFloor.TLS1_2),
                (),
            ),
            (
                "postgresql://db.example,%2Ftmp/app?sslmode=verify-full",
                {},
                ("tcp", False, None, None, None),
                (PLAINTEXT,),
            ),
            # A service file may name a remote hostaddr for a loopback host.
            ("host=localhost service=prod", {}, ("tcp", None, None, None, None), (UNDETERMINED,)),
        ],
        ids=["hostaddr-list", "explicit-empty-hostaddr", "explicit-empty-host", "socket-and-host", "default-and-host", "two-addresses", "uri-socket-and-host", "service-address"],
    )
    def test_each_host_is_judged_with_its_own_address(
        self,
        dsn: str,
        env: dict[str, str],
        facts: tuple[Any, ...],
        rules: tuple[str, ...],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        for name, value in env.items():
            monkeypatch.setenv(name, value)

        assert _facts(dsn) == facts
        assert TransportGuard().findings(transport.leg(dsn, target="forze_postgres:t")) == rules

    @pytest.mark.parametrize(
        ("dsn", "env"),
        [
            ("host=127.0.0.1 port=9 sslrootcert=system", {}),
            ("postgresql://127.0.0.1:9/app?sslrootcert=system", {}),
            ("host=127.0.0.1 port=9", {"PGSSLROOTCERT": "system"}),
            ("host=127.0.0.1 port=9 sslrootcert=system", {"PGSSLMODE": "verify-ca"}),
            ("host=127.0.0.1 port=9 sslmode=verify-ca sslrootcert=system", {}),
            ("host=127.0.0.1 port=9 sslrootcert=/etc/ca.pem", {}),
            ("host=127.0.0.1 port=9", {}),
        ],
        ids=["keyword", "uri", "variable", "variable-mode", "keyword-mode", "ca-file", "unset"],
    )
    def test_an_unset_sslmode_reads_as_libpq_s_default(
        self, dsn: str, env: dict[str, str], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        modes = {
            "prefer": (None, False, False),
            "verify-ca": (True, True, False),
            "verify-full": (True, True, True),
        }

        for name, value in env.items():
            monkeypatch.setenv(name, value)

        started = pq.PGconn.connect_start(dsn.encode())

        try:
            effective = next(
                option.val.decode()
                for option in started.info
                if option.keyword == b"sslmode" and option.val is not None
            )

        finally:
            started.finish()

        derived = transport.leg(dsn, target="forze_postgres:t")

        assert (derived.encrypted, derived.verifies_chain, derived.verifies_hostname) == modes[
            effective
        ]

    def test_before_libpq_16_system_is_a_file_name(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(transport.pq, "version", lambda: 150000)

        assert _facts("host=db.example sslrootcert=system")[1:4] == (None, False, False)

    def test_under_a_service_an_unset_sslmode_stays_undetermined(self) -> None:
        derived = transport.leg("host=db.example sslrootcert=system service=prod", target="t:x")

        assert TransportGuard().findings(derived) == (UNDETERMINED,)

    @pytest.mark.parametrize(
        ("dsn", "rules"),
        [
            # The service may name a socket directory, over which libpq ignores sslmode.
            ("service=app sslmode=verify-full ssl_min_protocol_version=TLSv1.2", (UNDETERMINED,)),
            (
                "service=app host=/run/postgresql sslmode=verify-full "
                "ssl_min_protocol_version=TLSv1.2 gssencmode=disable",
                (UNDETERMINED,),
            ),
            # An empty address is unset, so the service's host decides.
            (
                "service=app hostaddr='' sslmode=verify-full "
                "ssl_min_protocol_version=TLSv1.2 gssencmode=disable",
                (UNDETERMINED,),
            ),
            # TCP whatever the service sets: an address for every host, or a network host.
            (
                "service=app hostaddr=10.0.0.5 sslmode=verify-full "
                "ssl_min_protocol_version=TLSv1.2 gssencmode=disable",
                (),
            ),
            (
                "service=app host=db.example sslmode=verify-full "
                "ssl_min_protocol_version=TLSv1.2 gssencmode=disable",
                (),
            ),
        ],
        ids=["no-host", "socket-host", "empty-address", "every-address", "network-host"],
    )
    def test_a_channel_a_service_may_decide_stays_undetermined(
        self, dsn: str, rules: tuple[str, ...]
    ) -> None:
        assert TransportGuard().findings(transport.leg(dsn, target="t:x")) == rules

    def test_libpq_takes_the_socket_a_service_names(
        self, tmp_path: Any, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        services = tmp_path / "pg_service.conf"
        services.write_text(f"[app]\nhost={tmp_path}\n")
        monkeypatch.setenv("PGSERVICEFILE", str(services))
        dsn = "service=app sslmode=verify-full ssl_min_protocol_version=TLSv1.2"
        started = pq.PGconn.connect_start(dsn.encode())

        try:
            host = next(option.val for option in started.info if option.keyword == b"host")

        finally:
            started.finish()

        assert host == str(tmp_path).encode()
        assert transport.leg(dsn, target="t:x").encrypted is None

    @pytest.mark.parametrize(
        ("default", "dsn", "env", "gss"),
        [
            ("prefer", "host=db.example", {}, True),
            ("prefer", "host=db.example gssencmode=disable", {}, False),
            ("prefer", "host=db.example", {"PGGSSENCMODE": "disable"}, False),
            ("disable", "host=db.example", {}, False),
            ("disable", "host=db.example gssencmode=prefer", {}, True),
            ("disable", "host=db.example", {"PGGSSENCMODE": "require"}, True),
            ("disable", "host=db.example service=app", {}, True),
        ],
    )
    def test_a_leg_gssapi_may_carry_is_undetermined(
        self,
        default: str,
        dsn: str,
        env: dict[str, str],
        gss: bool,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setattr(transport, "_default_gssencmode", lambda: default)

        for name, value in env.items():
            monkeypatch.setenv(name, value)

        verified = f"{dsn} sslmode=verify-full ssl_min_protocol_version=TLSv1.2"
        findings = TransportGuard().findings(transport.leg(verified, target="t:x"))

        assert findings == ((UNDETERMINED,) if gss else ())

    @pytest.mark.parametrize(
        ("mode", "rules"),
        [
            ("disable", ()),
            ("prefer", (CHAIN_OFF, HOSTNAME_OFF)),
            ("require", (HOSTNAME_OFF,)),
            ("verify-ca", (HOSTNAME_OFF,)),
            ("verify-full", ()),
        ],
    )
    def test_a_declared_local_leg_gssapi_may_carry_is_held_to_the_tls_it_asks_for(
        self, mode: str, rules: tuple[str, ...], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(transport, "_default_gssencmode", lambda: "prefer")
        declared = LocalLeg(
            target="forze_postgres:t", channel="loopback", reachable_by="this pod", attested_by="ops"
        )
        guard = TransportGuard(
            policy=TransportPolicy(enforce=True, local=(declared,)), production=True
        )
        dsn = f"host=127.0.0.1 sslmode={mode} ssl_min_protocol_version=TLSv1.2"

        assert guard.findings(transport.leg(dsn, target="forze_postgres:t")) == rules

    def test_the_gssapi_default_is_the_one_libpq_reports(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.undo()
        compiled = next(
            option.compiled for option in pq.Conninfo.get_defaults() if option.keyword == b"gssencmode"
        )

        assert transport._default_gssencmode() == (compiled or b"disable").decode()

    def test_the_leg_carries_the_host_and_never_the_password(self) -> None:
        derived = transport.leg(_PLAINTEXT, target="forze_postgres:t")

        assert derived.host == "db-8812.example"
        assert "pw-5e1d" not in repr(derived)

    def test_a_string_that_does_not_parse_is_refused_without_its_text(self) -> None:
        with pytest.raises(CoreException) as caught:
            transport.leg("host=db password=se cret-71", target="forze_postgres:t")

        assert "cret-71" not in caught.value.summary
        assert caught.value.__cause__ is None
        assert caught.value.__suppress_context__


class TestTheFill:
    def test_without_a_request_the_string_is_unchanged(self) -> None:
        assert transport.apply(_PLAINTEXT, TransportPolicy()) is _PLAINTEXT

    def test_a_ca_file_and_a_tls13_floor_fill_what_is_unset(self) -> None:
        policy = TransportPolicy(ca_file="/etc/ca.pem", min_tls=TlsFloor.TLS1_3)

        filled = transport.apply("host=db.example sslmode=verify-full", policy)

        assert "sslrootcert=/etc/ca.pem" in filled
        assert "ssl_min_protocol_version=TLSv1.3" in filled
        assert _facts(filled)[-1] is TlsFloor.TLS1_3

    @pytest.mark.parametrize(
        ("dsn", "env"),
        [
            ("host=db.example sslrootcert=/own.pem ssl_min_protocol_version=TLSv1.2", {}),
            ("host=db.example", {"PGSSLROOTCERT": "/own.pem", "PGSSLMINPROTOCOLVERSION": "TLSv1.2"}),
            ("host=db.example service=prod", {}),
        ],
        ids=["string", "environment", "service"],
    )
    def test_what_the_deployment_set_or_may_set_is_kept(
        self, dsn: str, env: dict[str, str], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        for name, value in env.items():
            monkeypatch.setenv(name, value)

        policy = TransportPolicy(ca_file="/etc/ca.pem", min_tls=TlsFloor.TLS1_3)

        assert transport.apply(dsn, policy) == dsn

    def test_a_weaker_floor_the_deployment_wrote_is_reported(self) -> None:
        policy = TransportPolicy(min_tls=TlsFloor.TLS1_3)
        dsn = transport.apply(
            "host=db.example sslmode=verify-full ssl_min_protocol_version=TLSv1.2", policy
        )

        assert TransportGuard(policy=policy).findings(
            transport.leg(dsn, target="forze_postgres:t")
        ) == (FLOOR_BELOW,)


# ....................... #


class TestWhereItIsAdmitted:
    async def test_a_refused_pool_is_never_built(self, monkeypatch: pytest.MonkeyPatch) -> None:
        built = MagicMock()
        monkeypatch.setattr(client_module, "AsyncConnectionPool", built)

        with pytest.raises(CoreException) as caught:
            await PostgresClient().initialize(_PLAINTEXT, transport_guard=_ENFORCING)

        assert caught.value.details == {
            "target": "forze_postgres:PostgresClient",
            "rules": [PLAINTEXT],
        }
        assert "pw-5e1d" not in repr(caught.value.details)
        built.assert_not_called()

    async def test_the_pool_opens_on_the_filled_string(self, monkeypatch: pytest.MonkeyPatch) -> None:
        built = MagicMock()
        built.return_value.open = AsyncMock()
        monkeypatch.setattr(client_module, "AsyncConnectionPool", built)
        guard = TransportGuard(policy=TransportPolicy(ca_file="/etc/ca.pem"))
        client = PostgresClient()

        await client.initialize("host=db.example sslmode=verify-full", transport_guard=guard)

        assert "sslrootcert=/etc/ca.pem" in built.call_args.kwargs["conninfo"]
        assert client.transport_guard is guard

    async def test_the_step_judges_under_its_own_name(self) -> None:
        step = postgres_lifecycle_step("orders_db", dsn=_PLAINTEXT)
        client = PostgresClient()
        ctx = MagicMock()
        ctx.deps.exists.return_value = True
        ctx.deps.provide.side_effect = lambda key: _ENFORCING if key.name == "transport.guard" else client

        with pytest.raises(CoreException) as caught:
            await step.startup(ctx)

        assert caught.value.details["target"] == "forze_postgres:orders_db"

    def test_a_tenant_dsn_is_its_own_leg(self) -> None:
        routed = RoutedPostgresClient(
            secrets=MagicMock(),
            secret_ref_for_tenant={},
            tenant_provider=lambda: None,
            transport_target="forze_postgres:tenants",
        )

        derived = routed.transport_leg(_PLAINTEXT)

        assert derived.target == "forze_postgres:tenants"
        assert TransportGuard().findings(derived) == (PLAINTEXT,)

    async def test_the_rotation_verify_connection_is_judged_with_the_client_s_guard(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        connect = AsyncMock()
        monkeypatch.setattr("psycopg.AsyncConnection.connect", connect)
        secrets = MagicMock()
        secrets.resolve_str = AsyncMock(return_value=_PLAINTEXT)
        client = RoutedPostgresClient(
            secrets=secrets, secret_ref_for_tenant={}, tenant_provider=lambda: None
        )
        await client.startup(transport_guard=_ENFORCING)
        target = PostgresRotationTarget(secrets=secrets, client=client, role_pair=("app_a", "app_b"))

        with pytest.raises(CoreException) as caught:
            await target.verify(
                None, PendingCredential(ref=SecretRef(path="db/pending"), version=SecretVersion(token="v2"))
            )

        assert caught.value.details["target"] == "forze_postgres:rotation_verify"
        connect.assert_not_called()

    async def test_a_client_that_wraps_another_lends_the_rotation_check_its_guard(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        connect = AsyncMock()
        monkeypatch.setattr("psycopg.AsyncConnection.connect", connect)
        secrets = MagicMock()
        secrets.resolve_str = AsyncMock(return_value=_PLAINTEXT)
        inner = RoutedPostgresClient(secrets=secrets, secret_ref_for_tenant={}, tenant_provider=lambda: None)
        await inner.startup(transport_guard=_ENFORCING)

        class Wrapper:
            def __getattr__(self, name: str) -> Any:
                return getattr(inner, name)

        target = PostgresRotationTarget(secrets=secrets, client=Wrapper(), role_pair=("app_a", "app_b"))  # type: ignore[arg-type]

        with pytest.raises(CoreException) as caught:
            await target.verify(
                None, PendingCredential(ref=SecretRef(path="db/pending"), version=SecretVersion(token="v2"))
            )

        assert caught.value.details == {"target": "forze_postgres:rotation_verify", "rules": [PLAINTEXT]}
        connect.assert_not_called()

    async def test_a_client_with_no_guard_leaves_the_rotation_check_the_bound_one(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        connect = AsyncMock()
        monkeypatch.setattr("psycopg.AsyncConnection.connect", connect)
        secrets = MagicMock()
        secrets.resolve_str = AsyncMock(return_value=_PLAINTEXT)
        target = PostgresRotationTarget(secrets=secrets, client=object(), role_pair=("app_a", "app_b"))  # type: ignore[arg-type]
        target.bind_transport_guard(_ENFORCING)

        with pytest.raises(CoreException) as caught:
            await target.verify(
                None, PendingCredential(ref=SecretRef(path="db/pending"), version=SecretVersion(token="v2"))
            )

        assert caught.value.details == {"target": "forze_postgres:rotation_verify", "rules": [PLAINTEXT]}
        connect.assert_not_called()

    async def test_a_client_opened_without_a_guard_leaves_the_rotation_check_the_bound_one(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        connect = AsyncMock()
        monkeypatch.setattr("psycopg.AsyncConnection.connect", connect)
        built = MagicMock()
        built.return_value.open = AsyncMock()
        monkeypatch.setattr(client_module, "AsyncConnectionPool", built)
        secrets = MagicMock()
        secrets.resolve_str = AsyncMock(return_value=_PLAINTEXT)
        client = PostgresClient()
        await client.initialize("postgresql://app:pw@db.example/app?sslmode=verify-full")
        target = PostgresRotationTarget(secrets=secrets, client=client, role_pair=("app_a", "app_b"))
        target.bind_transport_guard(_ENFORCING)

        with pytest.raises(CoreException) as caught:
            await target.verify(
                None, PendingCredential(ref=SecretRef(path="db/pending"), version=SecretVersion(token="v2"))
            )

        assert caught.value.details == {"target": "forze_postgres:rotation_verify", "rules": [PLAINTEXT]}
        connect.assert_not_called()

    @pytest.mark.parametrize(
        "client_guard",
        [TransportGuard(), TransportGuard(production=True)],
        ids=["default", "reporting"],
    )
    async def test_apply_judges_the_pending_leg_before_the_password_changes(
        self, client_guard: TransportGuard
    ) -> None:
        secrets = MagicMock()
        secrets.resolve_str = AsyncMock(return_value=_PLAINTEXT)
        client = MagicMock(spec=["detached", "transaction", "execute", "transport_guard"])
        client.execute = AsyncMock()
        client.transport_guard = client_guard
        target = PostgresRotationTarget(secrets=secrets, client=client, role_pair=("app_a", "app_b"))
        target.bind_transport_guard(_ENFORCING)

        with pytest.raises(CoreException) as caught:
            await target.apply(
                None, PendingCredential(ref=SecretRef(path="db/pending"), version=SecretVersion(token="v2"))
            )

        assert caught.value.details == {"target": "forze_postgres:rotation_verify", "rules": [PLAINTEXT]}
        client.execute.assert_not_awaited()

    async def test_the_verify_connection_takes_the_scope_s_policy_over_a_default_guard(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        connect = AsyncMock(side_effect=OSError("stop"))
        monkeypatch.setattr("psycopg.AsyncConnection.connect", connect)
        secrets = MagicMock()
        secrets.resolve_str = AsyncMock(
            return_value="postgresql://app:pw@db.example/app?sslmode=verify-full"
        )
        client = MagicMock(spec=["transport_guard"])
        client.transport_guard = TransportGuard()
        target = PostgresRotationTarget(secrets=secrets, client=client, role_pair=("app_a", "app_b"))
        target.bind_transport_guard(
            TransportGuard(policy=TransportPolicy(enforce=True, ca_file="/scope-ca.pem"), production=True)
        )

        with pytest.raises(CoreException):
            await target.verify(
                None, PendingCredential(ref=SecretRef(path="db/pending"), version=SecretVersion(token="v2"))
            )

        assert "sslrootcert=/scope-ca.pem" in connect.call_args.args[0]

    async def test_the_wake_listener_is_judged_before_it_connects(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        connect = AsyncMock()
        monkeypatch.setattr("psycopg.AsyncConnection.connect", connect)
        wakes = PostgresDurableRunWakes(dsn=_PLAINTEXT)
        wakes.bind_transport_guard(_ENFORCING)

        with pytest.raises(CoreException) as caught:
            await wakes.listen(lambda name: None)

        assert caught.value.code == TRANSPORT_REFUSED
        assert caught.value.details["target"] == "forze_postgres:durable_wakes"
        connect.assert_not_called()

    async def test_the_recovery_step_binds_the_runtime_s_guard_to_its_wake_source(self) -> None:
        bound: list[TransportGuard] = []

        class _Source:
            def bind_transport_guard(self, guard: TransportGuard) -> None:
                bound.append(guard)

            async def listen(self, wake: Any) -> None:
                await asyncio.Event().wait()

        registry = DurableFunctionRegistry()
        step = durable_recovery_background_lifecycle_step(
            runner=DurableFunctionRunner(registry=registry),
            interval=timedelta(hours=1),
            wake=_Source(),
        )
        runtime = ExecutionRuntime(
            deps=DepsRegistry.from_modules(MockDepsModule(state=MockState())).freeze()
        )

        async with runtime.scope():
            ctx = runtime.get_context()
            await step.startup(ctx)
            await step.shutdown(ctx)

        assert len(bound) == 1
        assert isinstance(bound[0], TransportGuard)


# ....................... #


class TestAnOpenClient:
    async def test_a_later_guard_judges_the_open_leg(self, monkeypatch: pytest.MonkeyPatch) -> None:
        built = MagicMock()
        built.return_value.open = AsyncMock()
        monkeypatch.setattr(client_module, "AsyncConnectionPool", built)
        client = PostgresClient()
        await client.initialize(_PLAINTEXT)

        with pytest.raises(CoreException) as caught:
            await client.initialize(
                _PLAINTEXT, transport_guard=_ENFORCING, transport_target="forze_postgres:pg"
            )

        assert caught.value.details == {"target": "forze_postgres:pg", "rules": [PLAINTEXT]}
        assert built.call_count == 1

    async def test_an_admitted_later_guard_is_the_one_the_client_carries(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        built = MagicMock()
        built.return_value.open = AsyncMock()
        monkeypatch.setattr(client_module, "AsyncConnectionPool", built)
        client = PostgresClient()
        await client.initialize("host=db.example sslmode=verify-full")

        await client.initialize("host=db.example sslmode=verify-full", transport_guard=_ENFORCING)

        assert client.transport_guard is _ENFORCING
