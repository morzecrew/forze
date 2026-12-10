"""pymongo legs: the facts read from a connection string, and where they are admitted."""

from __future__ import annotations

import socket
import ssl
import warnings
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from pymongo import AsyncMongoClient
from pymongo.errors import ConfigurationError

from forze.application.contracts.secrets import PendingCredential, SecretRef, SecretVersion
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
from forze.base.exceptions import CoreException, ExceptionKind
from forze_mongo.adapters.rotation_target import MongoRotationTarget
from forze_mongo.execution.lifecycle.pool import mongo_lifecycle_step
from forze_mongo.kernel import transport
from forze_mongo.kernel.client import MongoClient, RoutedMongoClient
from forze_mongo.kernel.client import client as client_module
from tests.support.tls_peer import make_pki

# ----------------------- #

_ENFORCING = TransportGuard(policy=TransportPolicy(enforce=True), production=True)
_PLAINTEXT = "mongodb://app:pw-a41f@mongo-9921.example:27017/app"
_PENDING = PendingCredential(ref=SecretRef(path="db/pending"), version=SecretVersion(token="v2"))


@pytest.fixture(scope="module")
def ca_file(tmp_path_factory: pytest.TempPathFactory) -> str:
    return make_pki(tmp_path_factory.mktemp("pki")).ca_file


def _driver(uri: str) -> tuple[bool, bool | None, bool | None] | None:
    """What the async client configures for *uri*: ``(encrypted, chain, hostname)``, or ``None``
    where it refuses the string."""

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")

        try:
            options = AsyncMongoClient(uri, connect=False).options.pool_options

        except (ConfigurationError, ValueError):
            return None

    context = options._ssl_context  # pyright: ignore[reportPrivateUsage]

    if context is None:
        return (False, None, None)

    chain = context.verify_mode == ssl.CERT_REQUIRED

    return (True, chain, chain and (context.check_hostname or not options.tls_allow_invalid_hostnames))


def _facts(uri: str) -> tuple[Any, ...]:
    derived = transport.leg(uri, target="forze_mongo:t")

    return (
        derived.channel,
        derived.encrypted,
        derived.verifies_chain,
        derived.verifies_hostname,
        derived.min_tls,
    )


class TestTheLeg:
    @pytest.fixture(autouse=True)
    def _no_dns(self, monkeypatch: pytest.MonkeyPatch) -> None:
        def refuse(*args: object, **kwargs: object) -> None:
            raise AssertionError("a leg derivation resolved a name")

        monkeypatch.setattr(socket, "getaddrinfo", refuse)

    @pytest.mark.parametrize(
        ("uri", "facts", "rules"),
        [
            ("mongodb://db.example/app", ("tcp", False, None, None, None), (PLAINTEXT,)),
            ("mongodb://db.example/app?ssl=false", ("tcp", False, None, None, None), (PLAINTEXT,)),
            ("mongodb://db.example/app?tls=true", ("tcp", True, True, True, TlsFloor.TLS1_2), ()),
            ("mongodb://db.example/app?ssl=true", ("tcp", True, True, True, TlsFloor.TLS1_2), ()),
            ("mongodb+srv://cluster.example/app", ("tcp", True, True, True, TlsFloor.TLS1_2), ()),
            ("mongodb+srv://cluster.example/app?tls=false", ("tcp", False, None, None, None), (PLAINTEXT,)),
            (
                "mongodb://db.example/?tls=true&tlsInsecure=true",
                ("tcp", True, False, False, TlsFloor.TLS1_2),
                (CHAIN_OFF, HOSTNAME_OFF),
            ),
            (
                "mongodb://db.example/?tls=true&tlsAllowInvalidCertificates=true",
                ("tcp", True, False, False, TlsFloor.TLS1_2),
                (CHAIN_OFF, HOSTNAME_OFF),
            ),
            (
                "mongodb://db.example/?tls=true&tlsAllowInvalidHostnames=true",
                ("tcp", True, True, False, TlsFloor.TLS1_2),
                (HOSTNAME_OFF,),
            ),
            ("mongodb://a.example,b.example:27018/?replicaSet=rs&tls=true", ("tcp", True, True, True, TlsFloor.TLS1_2), ()),
            ("mongodb://localhost:27017/app?directConnection=true", ("loopback", False, None, None, None), ()),
            ("mongodb://localhost:27017/app?loadBalanced=true", ("loopback", False, None, None, None), ()),
            ("mongodb://%2Ftmp%2Fmongodb-27017.sock/app?directConnection=true", ("unix", False, None, None, None), ()),
            (
                "mongodb://%2Ftmp%2Fmongodb-27017.sock/app?tls=true&directConnection=true",
                ("unix", None, True, True, TlsFloor.TLS1_2),
                (),
            ),
            ("mongodb://localhost,db.example/app", ("tcp", False, None, None, None), (PLAINTEXT,)),
            ("mongodb://db.example/app?tls=TRUE", ("tcp", None, None, None, None), (UNDETERMINED,)),
            ("mongodb://db.example/?tlsCAFile=/ca.pem", ("tcp", True, True, True, TlsFloor.TLS1_2), ()),
            (
                "mongodb://db.example/?tlsAllowInvalidHostnames=false",
                ("tcp", True, True, True, TlsFloor.TLS1_2),
                (),
            ),
            ("mongodb://db.example/?tlsInsecure=false", ("tcp", True, True, True, TlsFloor.TLS1_2), ()),
            ("mongodb://db.example/?tlsAllowInvalidHostnames=true", ("tcp", False, None, None, None), (PLAINTEXT,)),
            ("mongodb://db.example/app?tls=yes", ("tcp", None, None, None, None), (UNDETERMINED,)),
            (
                "mongodb://db.example/app?tls=true&tlsAllowInvalidHostnames=maybe",
                ("tcp", True, True, None, TlsFloor.TLS1_2),
                (UNDETERMINED,),
            ),
        ],
    )
    def test_facts_and_findings(self, uri: str, facts: tuple[Any, ...], rules: tuple[str, ...]) -> None:
        assert _facts(uri) == facts
        assert TransportGuard().findings(transport.leg(uri, target="forze_mongo:t")) == rules

    @pytest.mark.parametrize(
        ("uri", "facts", "rules"),
        [
            ("mongodb://db.example?tls=true", ("tcp", True, True, True, TlsFloor.TLS1_2), ()),
            ("mongodb://db.example:27017?tls=true", ("tcp", True, True, True, TlsFloor.TLS1_2), ()),
            ("mongodb://db.example/?tls=true", ("tcp", True, True, True, TlsFloor.TLS1_2), ()),
            ("mongodb://db.example/app?tls=true", ("tcp", True, True, True, TlsFloor.TLS1_2), ()),
            ("mongodb+srv://u:pw@cluster.example?tls=false", ("tcp", False, None, None, None), (PLAINTEXT,)),
            ("mongodb+srv://u:pw@cluster.example/?tls=false", ("tcp", False, None, None, None), (PLAINTEXT,)),
            (
                "mongodb+srv://u:pw@cluster.example?tlsInsecure=true",
                ("tcp", True, False, False, TlsFloor.TLS1_2),
                (CHAIN_OFF, HOSTNAME_OFF),
            ),
            (
                "mongodb+srv://u:pw@cluster.example/app?tlsInsecure=true",
                ("tcp", True, False, False, TlsFloor.TLS1_2),
                (CHAIN_OFF, HOSTNAME_OFF),
            ),
        ],
        ids=["host?q", "host:port?q", "host/?q", "host/db?q", "srv?q", "srv/?q", "srv?insecure", "srv/db?insecure"],
    )
    def test_the_options_are_read_wherever_the_query_starts(
        self, uri: str, facts: tuple[Any, ...], rules: tuple[str, ...]
    ) -> None:
        assert _facts(uri) == facts
        assert TransportGuard().findings(transport.leg(uri, target="forze_mongo:t")) == rules

    @pytest.mark.parametrize(
        "uri",
        [
            "mongodb://db.example?tls=true",
            "mongodb://db.example:27017?tls=true",
            "mongodb://u:pw@a.example,b.example:27018?replicaSet=rs",
            "mongodb+srv://u:pw@cluster.example?retryWrites=true",
            "mongodb://%2Ftmp%2Fmongodb-27017.sock?tls=false",
        ],
    )
    def test_a_string_pymongo_accepts_is_never_refused_by_the_reader(self, uri: str) -> None:
        AsyncMongoClient(uri, connect=False)

        transport.leg(uri, target="forze_mongo:t")

    @pytest.mark.parametrize(
        "query",
        [
            "a.example/admin?tls=true&directConnection=false",
            "a.example/admin?tls=true&directConnection=true",
            "a.example,b.example/admin?tls=true&directConnection=false",
            "a.example,b.example/admin?tls=true&directConnection=true",
            "a.example,b.example/admin?tls=true&directConnection=TRUE",
            "a.example,b.example/admin?tls=true&loadBalanced=false",
            "a.example,b.example/admin?tls=true&loadBalanced=true",
            "a.example/admin?tls=true&loadBalanced=true&directConnection=false",
            "a.example/admin?tls=true&loadBalanced=true&directConnection=true",
            "a.example/admin?tls=true&loadBalanced=true&replicaSet=rs",
            "a.example/admin?tls=true&loadBalanced=false&replicaSet=rs",
            "a.example,b.example/admin?tls=true&srvMaxHosts=0",
            "a.example/admin?tls=true&srvServiceName=mongo",
        ],
    )
    @pytest.mark.parametrize("scheme", ["mongodb", "mongodb+srv"])
    def test_a_topology_is_refused_exactly_where_pymongo_refuses_it(
        self, scheme: str, query: str
    ) -> None:
        uri = f"{scheme}://u:pw@{query}"

        with warnings.catch_warnings():
            warnings.simplefilter("ignore")

            try:
                AsyncMongoClient(uri, connect=False)

            except ConfigurationError:
                with pytest.raises(CoreException):
                    transport.leg(uri, target="forze_mongo:t")

                return

        transport.leg(uri, target="forze_mongo:t")

    @pytest.mark.parametrize("value", ["true", "false", "TRUE", "True", "FALSE", "False", "1", "0", "yes", ""])
    @pytest.mark.parametrize(
        "query",
        [
            "tls={}",
            "ssl={}",
            "tls=true&tls={}",
            "tls=true&tlsInsecure={}",
            "tls=true&tlsAllowInvalidCertificates={}",
            "tls=true&tlsAllowInvalidHostnames={}",
            "tls=true&tlsDisableOCSPEndpointCheck={}",
            "tlsInsecure={}",
            "tlsAllowInvalidCertificates={}",
            "tlsAllowInvalidHostnames={}",
            "tlsDisableOCSPEndpointCheck={}",
        ],
    )
    def test_the_reader_states_no_fact_the_driver_contradicts(self, query: str, value: str) -> None:
        uri = "mongodb://db.example/?" + query.format(value)
        driver = _driver(uri)
        derived = transport.leg(uri, target="forze_mongo:t")
        read = (derived.encrypted, derived.verifies_chain, derived.verifies_hostname)

        if driver is None:
            return

        assert all(fact is None or fact == seen for fact, seen in zip(read, driver, strict=True))

        if not TransportGuard().findings(derived):
            assert driver == (True, True, True)

    @pytest.mark.parametrize(
        ("uri", "facts", "rules"),
        [
            ("mongodb://localhost:27017/app", ("tcp", False, None, None, None), (PLAINTEXT,)),
            ("mongodb://localhost:27017/app?directConnection=false", ("tcp", False, None, None, None), (PLAINTEXT,)),
            ("mongodb://localhost:27017/app?directConnection=TRUE", ("tcp", False, None, None, None), (PLAINTEXT,)),
            ("mongodb://localhost:27017/app?loadBalanced=True", ("tcp", False, None, None, None), (PLAINTEXT,)),
            ("mongodb://localhost:27017/app?replicaSet=rs0", ("tcp", False, None, None, None), (PLAINTEXT,)),
            ("mongodb://%2Ftmp%2Fmongodb-27017.sock/app", ("tcp", False, None, None, None), (PLAINTEXT,)),
            (
                "mongodb://%2Ftmp%2Fmongodb-27017.sock/app?tls=true",
                ("tcp", None, True, True, TlsFloor.TLS1_2),
                (UNDETERMINED,),
            ),
            ("mongodb://localhost:27017/app?tls=true", ("tcp", True, True, True, TlsFloor.TLS1_2), ()),
        ],
    )
    def test_a_seed_that_is_not_direct_reaches_the_members_it_names(
        self, uri: str, facts: tuple[Any, ...], rules: tuple[str, ...]
    ) -> None:
        # pymongo connects to the hosts a seed's replica set advertises, which may be remote.
        assert _facts(uri) == facts
        assert TransportGuard().findings(transport.leg(uri, target="forze_mongo:t")) == rules

    def test_a_local_plaintext_leg_needs_a_declaration_in_production(self) -> None:
        derived = transport.leg("mongodb://127.0.0.1/app?directConnection=true", target="forze_mongo:t")

        assert TransportGuard(production=True).findings(derived) == (LOCAL_UNDECLARED,)

    def test_a_tls13_floor_is_below_what_pymongo_can_be_told(self) -> None:
        guard = TransportGuard(policy=TransportPolicy(min_tls=TlsFloor.TLS1_3))

        assert guard.findings(transport.leg("mongodb+srv://c.example/", target="t:x")) == (
            FLOOR_BELOW,
        )

    def test_the_leg_carries_hosts_and_never_the_password(self) -> None:
        derived = transport.leg(_PLAINTEXT, target="forze_mongo:t")

        assert derived.host == "mongo-9921.example"
        assert "pw-a41f" not in repr(derived)

    @pytest.mark.parametrize(
        "uri",
        [
            "postgres://u:pw-c9@db.example/x",
            "mongodb://u:pw-c9@db.example/?tlsInsecure=true&tlsAllowInvalidCertificates=true",
            "mongodb://u:pw-c9@db.example:notaport/",
        ],
    )
    def test_a_string_that_does_not_parse_is_refused_without_its_text(self, uri: str) -> None:
        with pytest.raises(CoreException) as caught:
            transport.leg(uri, target="forze_mongo:t")

        assert "pw-c9" not in caught.value.summary
        assert caught.value.__suppress_context__


class TestTheFill:
    def test_a_ca_file_fills_tls_ca_file_on_a_tls_leg(self, ca_file: str) -> None:
        policy = TransportPolicy(ca_file=ca_file)

        assert transport.client_options("mongodb+srv://c.example/", policy) == {
            "tlsCAFile": ca_file
        }

    @pytest.mark.parametrize(
        "uri",
        ["mongodb://db.example/", "mongodb://db.example/?tls=true&tlsCAFile=/own.pem"],
        ids=["plaintext", "own-ca"],
    )
    def test_nothing_is_filled_where_tls_is_off_or_a_ca_is_set(self, uri: str) -> None:
        assert transport.client_options(uri, TransportPolicy(ca_file="/etc/ca.pem")) == {}

    def test_a_tls_option_alone_is_a_tls_leg_to_fill(self, ca_file: str) -> None:
        policy = TransportPolicy(ca_file=ca_file)

        assert transport.client_options("mongodb://db.example/?tlsCRLFile=/crl.pem", policy) == {
            "tlsCAFile": ca_file
        }

    def test_without_a_ca_file_nothing_is_filled(self) -> None:
        policy = TransportPolicy(min_tls=TlsFloor.TLS1_3)

        assert transport.client_options("mongodb+srv://c.example/", policy) == {}


class TestWhereItIsAdmitted:
    async def test_a_refused_client_is_never_built(self, monkeypatch: pytest.MonkeyPatch) -> None:
        built = MagicMock()
        monkeypatch.setattr(client_module, "AsyncMongoClient", built)

        with pytest.raises(CoreException) as caught:
            await MongoClient().initialize(_PLAINTEXT, db_name="app", transport_guard=_ENFORCING)

        assert caught.value.details == {"target": "forze_mongo:MongoClient", "rules": [PLAINTEXT]}
        built.assert_not_called()

    async def test_the_client_is_built_with_the_filled_ca(
        self, monkeypatch: pytest.MonkeyPatch, ca_file: str
    ) -> None:
        built = MagicMock()
        monkeypatch.setattr(client_module, "AsyncMongoClient", built)
        guard = TransportGuard(policy=TransportPolicy(ca_file=ca_file))
        client = MongoClient()

        await client.initialize("mongodb://db.example/?tls=true", db_name="app", transport_guard=guard)

        assert built.call_args.kwargs["tlsCAFile"] == ca_file
        assert client.transport_guard is guard

    async def test_a_ca_file_that_does_not_load_is_a_configuration_error(
        self, tmp_path: Path
    ) -> None:
        guard = TransportGuard(policy=TransportPolicy(ca_file=str(tmp_path / "missing.pem")))

        with pytest.raises(CoreException) as caught:
            await MongoClient().initialize(
                "mongodb://db.example/?tls=true", db_name="app", transport_guard=guard
            )

        assert caught.value.kind is ExceptionKind.CONFIGURATION

    async def test_the_step_judges_under_its_own_name(self) -> None:
        step = mongo_lifecycle_step("catalog", uri=_PLAINTEXT, db_name="app")
        client = MongoClient()
        ctx = MagicMock()
        ctx.deps.exists.return_value = True
        ctx.deps.provide.side_effect = lambda key: _ENFORCING if key.name == "transport.guard" else client

        with pytest.raises(CoreException) as caught:
            await step.startup(ctx)

        assert caught.value.details["target"] == "forze_mongo:catalog"

    def test_a_tenant_uri_is_its_own_leg(self) -> None:
        routed = RoutedMongoClient(
            secrets=MagicMock(),
            secret_ref_for_tenant={},
            tenant_provider=lambda: None,
            database_name_for_tenant=lambda tenant: "app",
        )

        derived = routed.transport_leg(_PLAINTEXT)

        assert derived.target == "forze_mongo:RoutedMongoClient"
        assert TransportGuard().findings(derived) == (PLAINTEXT,)

    async def test_the_rotation_verify_client_is_judged_with_the_client_s_guard(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from forze_mongo.adapters import rotation_target as rotation_module

        built = MagicMock()
        monkeypatch.setattr(rotation_module, "AsyncMongoClient", built)
        secrets = MagicMock()
        secrets.resolve_str = AsyncMock(return_value=_PLAINTEXT)
        client = RoutedMongoClient(
            secrets=secrets,
            secret_ref_for_tenant={},
            tenant_provider=lambda: None,
            database_name_for_tenant=lambda tenant: "app",
        )
        await client.startup(transport_guard=_ENFORCING)
        target = MongoRotationTarget(secrets=secrets, client=client, user_pair=("app_a", "app_b"))

        with pytest.raises(CoreException) as caught:
            await target.verify(
                None, PendingCredential(ref=SecretRef(path="db/pending"), version=SecretVersion(token="v2"))
            )

        assert caught.value.details["target"] == "forze_mongo:rotation_verify"
        built.assert_not_called()

    async def test_a_client_that_wraps_another_lends_the_rotation_check_its_guard(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from forze_mongo.adapters import rotation_target as rotation_module

        built = MagicMock()
        monkeypatch.setattr(rotation_module, "AsyncMongoClient", built)
        monkeypatch.setattr(client_module, "AsyncMongoClient", MagicMock())
        secrets = MagicMock()
        secrets.resolve_str = AsyncMock(return_value=_PLAINTEXT)
        inner = MongoClient()
        await inner.initialize("mongodb+srv://u:pw@cluster.example/app", db_name="app", transport_guard=_ENFORCING)

        class Wrapper:
            def __getattr__(self, name: str) -> Any:
                return getattr(inner, name)

        target = MongoRotationTarget(secrets=secrets, client=Wrapper(), user_pair=("app_a", "app_b"))  # type: ignore[arg-type]

        with pytest.raises(CoreException) as caught:
            await target.verify(None, _PENDING)

        assert caught.value.details == {"target": "forze_mongo:rotation_verify", "rules": [PLAINTEXT]}
        built.assert_not_called()

    async def test_a_client_with_no_guard_leaves_the_rotation_check_the_bound_one(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from forze_mongo.adapters import rotation_target as rotation_module

        built = MagicMock()
        monkeypatch.setattr(rotation_module, "AsyncMongoClient", built)
        secrets = MagicMock()
        secrets.resolve_str = AsyncMock(return_value=_PLAINTEXT)
        target = MongoRotationTarget(secrets=secrets, client=object(), user_pair=("app_a", "app_b"))  # type: ignore[arg-type]
        target.bind_transport_guard(_ENFORCING)

        with pytest.raises(CoreException) as caught:
            await target.verify(None, _PENDING)

        assert caught.value.details == {"target": "forze_mongo:rotation_verify", "rules": [PLAINTEXT]}
        built.assert_not_called()


    async def test_a_client_opened_without_a_guard_leaves_the_rotation_check_the_bound_one(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from forze_mongo.adapters import rotation_target as rotation_module

        built = MagicMock()
        monkeypatch.setattr(rotation_module, "AsyncMongoClient", built)
        monkeypatch.setattr(client_module, "AsyncMongoClient", MagicMock())
        secrets = MagicMock()
        secrets.resolve_str = AsyncMock(return_value=_PLAINTEXT)
        client = MongoClient()
        await client.initialize("mongodb+srv://u:pw@cluster.example/app", db_name="app")
        target = MongoRotationTarget(secrets=secrets, client=client, user_pair=("app_a", "app_b"))
        target.bind_transport_guard(_ENFORCING)

        with pytest.raises(CoreException) as caught:
            await target.verify(None, _PENDING)

        assert caught.value.details == {"target": "forze_mongo:rotation_verify", "rules": [PLAINTEXT]}
        built.assert_not_called()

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
        client = MagicMock(spec=["db", "transport_guard"])
        client.db = AsyncMock()
        client.transport_guard = client_guard
        target = MongoRotationTarget(secrets=secrets, client=client, user_pair=("app_a", "app_b"))
        target.bind_transport_guard(_ENFORCING)

        with pytest.raises(CoreException) as caught:
            await target.apply(None, _PENDING)

        assert caught.value.details == {"target": "forze_mongo:rotation_verify", "rules": [PLAINTEXT]}
        client.db.assert_not_awaited()


    async def test_apply_reaches_a_replica_set_that_is_not_direct(self) -> None:
        secrets = MagicMock()
        secrets.resolve_str = AsyncMock(
            return_value="mongodb://alice:pw@db1.example,db2.example/admin?tls=true&directConnection=false"
        )
        client = MagicMock(spec=["db", "transport_guard"])
        database = MagicMock()
        database.command = AsyncMock()
        client.db = AsyncMock(return_value=database)
        client.transport_guard = TransportGuard()
        target = MongoRotationTarget(secrets=secrets, client=client, user_pair=("app_a", "app_b"))

        await target.apply(None, _PENDING)

        assert database.command.await_args.args[0]["updateUser"] == "alice"


# ....................... #


class TestAnOpenClient:
    async def test_a_later_guard_judges_the_open_leg(self, monkeypatch: pytest.MonkeyPatch) -> None:
        built = MagicMock()
        monkeypatch.setattr(client_module, "AsyncMongoClient", built)
        client = MongoClient()
        await client.initialize(_PLAINTEXT, db_name="app")

        with pytest.raises(CoreException) as caught:
            await client.initialize(
                _PLAINTEXT, db_name="app", transport_guard=_ENFORCING, transport_target="forze_mongo:m"
            )

        assert caught.value.details == {"target": "forze_mongo:m", "rules": [PLAINTEXT]}
        assert built.call_count == 1

    async def test_an_admitted_later_guard_is_the_one_the_client_carries(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(client_module, "AsyncMongoClient", MagicMock())
        client = MongoClient()
        await client.initialize("mongodb+srv://u:pw@cluster.example/app", db_name="app")

        await client.initialize(
            "mongodb+srv://u:pw@cluster.example/app", db_name="app", transport_guard=_ENFORCING
        )

        assert client.transport_guard is _ENFORCING
