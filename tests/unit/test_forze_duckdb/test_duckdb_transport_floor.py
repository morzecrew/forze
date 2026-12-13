"""DuckDB legs: the facts read from settings, typed stores and sources, and where they are
admitted. The handshakes against real peers run in
``tests/integration/test_forze_duckdb/test_duckdb_transport_peers.py``, which installs ``httpfs``."""

from __future__ import annotations

import json
from datetime import timedelta
from typing import Any
from unittest.mock import AsyncMock, MagicMock, Mock
from uuid import UUID

import pytest
from pydantic import BaseModel, SecretStr

from forze.application.contracts.crypto import CryptoPolicy, CryptoPurpose
from forze.application.contracts.secrets import SecretRef
from forze.application.contracts.transport import (
    CHAIN_OFF,
    FLOOR_BELOW,
    HOSTNAME_OFF,
    LOCAL_UNDECLARED,
    PLAINTEXT,
    TRANSPORT_REFUSED,
    UNDETERMINED,
    TlsFloor,
    TransportEvidence,
    TransportGuard,
    TransportLeg,
    TransportPolicy,
)
from forze.application.integrations.crypto import InMemoryCryptoEvidenceLedger
from forze.base.exceptions import CoreException
from forze_duckdb import (
    CsvSource,
    DeltaSource,
    DuckDbClient,
    DuckLakeCatalogCredentials,
    DuckLakeTenantCatalog,
    GcsCredentials,
    LakeCatalogCredentials,
    LakeTenantCatalog,
    ParquetSource,
    RoutedDuckDbClient,
    S3Credentials,
    S3SecretPayload,
)
from forze_duckdb.execution.lifecycle import duckdb_lifecycle_step
from forze_duckdb.kernel import transport
from forze_duckdb.kernel.client import client as client_module
from forze_duckdb.kernel.client import routed_client
from forze_duckdb.kernel.credentials import GcsSecretPayload
from forze_kits.adapters.secrets import MappingSecrets

# ----------------------- #

_ENFORCING = TransportGuard(policy=TransportPolicy(enforce=True), production=True)
_PRODUCTION = TransportGuard(production=True)
_TARGET = "forze_duckdb:t"
_HTTPFS = transport.httpfs(None)
_A = UUID("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
_PROXIES = ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy")


@pytest.fixture(autouse=True)
def _no_ambient_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in (*_PROXIES, "PGSSLMODE", "PGSSLMINPROTOCOLVERSION", "PGHOSTADDR", "PGSERVICE"):
        monkeypatch.delenv(name, raising=False)


def _s3(**fields: Any) -> S3SecretPayload:
    return S3SecretPayload(access_key_id="AK", secret_access_key=SecretStr("SK"), **fields)


def _facts(leg: TransportLeg) -> tuple[Any, ...]:
    return (
        leg.host,
        leg.channel,
        leg.encrypted,
        leg.verifies_chain,
        leg.verifies_hostname,
        leg.min_tls,
        leg.port,
    )


_TLS = (True, True, True, TlsFloor.TLS1_2)
_CLEAR = (False, None, None, None)


class _OtherStorePayload(BaseModel):
    """A store credential this module has no reader for, as a custom store would render."""

    account: str = "lake"


# ....................... #


class TestHttpfs:
    @pytest.mark.parametrize(
        ("config", "statements", "expected"),
        [
            (None, (), (True, False)),
            ({"httpfs_client_implementation": "curl"}, (), (True, False)),
            ({"httpfs_client_implementation": "httplib"}, (), (False, False)),
            (
                {
                    "httpfs_client_implementation": "httplib",
                    "enable_server_cert_verification": True,
                },
                (),
                (True, False),
            ),
            (
                {"httpfs_client_implementation": "httplib", "enable_server_cert_verification": "1"},
                (),
                (None, False),
            ),
            (None, ("SET httpfs_client_implementation='httplib'",), (None, False)),
            (None, ("SET GLOBAL Enable_Server_Cert_Verification=false",), (None, False)),
            ({"http_proxy": "proxy.example:3128"}, (), (True, True)),
            (None, ("SET http_proxy='proxy.example:3128'",), (True, True)),
            # DuckDB reads setting names in any case.
            ({"HTTPFS_CLIENT_IMPLEMENTATION": "httplib"}, (), (False, False)),
            (
                {
                    "Httpfs_Client_Implementation": "httplib",
                    "ENABLE_SERVER_CERT_VERIFICATION": True,
                },
                (),
                (True, False),
            ),
            ({"HTTP_PROXY": "proxy.example:3128"}, (), (True, True)),
        ],
        ids=[
            "default",
            "curl",
            "httplib",
            "httplib-verifying",
            "httplib-unread-flag",
            "sql-implementation",
            "sql-verification",
            "proxy-setting",
            "sql-proxy",
            "upper-httplib",
            "mixed-httplib-verifying",
            "upper-proxy-setting",
        ],
    )
    def test_the_settings_read(self, config: Any, statements: Any, expected: Any) -> None:
        read = transport.httpfs(config, statements)

        assert (read.verifies, read.proxy) == expected


class TestTheLeg:
    def test_the_default_extension_repository_is_plaintext(self) -> None:
        leg = transport.extension_leg(None, target=_TARGET, settings=_HTTPFS)

        assert leg is not None
        assert _facts(leg) == ("extensions.duckdb.org", "tcp", *_CLEAR, 80)
        assert _PRODUCTION.findings(leg) == (PLAINTEXT,)

    @pytest.mark.parametrize(
        ("config", "rules"),
        [
            ({}, ()),
            ({"httpfs_client_implementation": "httplib"}, (CHAIN_OFF, HOSTNAME_OFF)),
        ],
        ids=["curl", "httplib"],
    )
    def test_an_https_mirror_is_judged_as_httpfs_runs_it(self, config: Any, rules: Any) -> None:
        config = {**config, "custom_extension_repository": "https://mirror.example/duckdb"}
        leg = transport.extension_leg(config, target=_TARGET, settings=transport.httpfs(config))

        assert leg is not None
        assert leg.host == "mirror.example"
        assert leg.port == 443
        assert _PRODUCTION.findings(leg) == rules

    def test_the_repository_setting_is_read_in_any_case(self) -> None:
        config = {"CUSTOM_EXTENSION_REPOSITORY": "https://mirror.example/duckdb"}
        leg = transport.extension_leg(config, target=_TARGET, settings=_HTTPFS)

        assert leg is not None
        assert leg.host == "mirror.example"
        assert _PRODUCTION.findings(leg) == ()

    # DuckDB reads a file: URI, whatever its host, from the local filesystem.
    @pytest.mark.parametrize(
        "repository",
        [
            "/opt/duckdb/extensions",
            "file:///opt/duckdb/extensions",
            "file://localhost/opt/duckdb/extensions",
        ],
    )
    def test_a_local_repository_opens_no_leg(self, repository: str) -> None:
        config = {"custom_extension_repository": repository}

        assert transport.extension_leg(config, target=_TARGET, settings=_HTTPFS) is None

    def test_a_repository_on_another_scheme_is_undetermined(self) -> None:
        config = {"custom_extension_repository": "s3://mirror/duckdb"}
        leg = transport.extension_leg(config, target=_TARGET, settings=_HTTPFS)

        assert leg is not None
        assert _PRODUCTION.findings(leg) == (UNDETERMINED,)

    @pytest.mark.parametrize(
        ("payload", "facts", "rules"),
        [
            (_s3(), ("s3.amazonaws.com", "tcp", *_TLS, 443), ()),
            (
                _s3(endpoint="minio.example:9000", use_ssl=False),
                ("minio.example", "tcp", *_CLEAR, 9000),
                (PLAINTEXT,),
            ),
            (
                _s3(endpoint="localhost:9000", use_ssl=False),
                ("localhost", "loopback", *_CLEAR, 9000),
                (LOCAL_UNDECLARED,),
            ),
            (
                _s3(endpoint="http://minio.example:9000"),
                (None, "tcp", None, None, None, None, None),
                (UNDETERMINED,),
            ),
            (
                GcsSecretPayload(key_id="k", secret=SecretStr("s")),
                ("storage.googleapis.com", "tcp", *_TLS, 443),
                (),
            ),
            (
                _OtherStorePayload(),
                (None, "tcp", None, None, None, None, None),
                (UNDETERMINED,),
            ),
        ],
        ids=[
            "s3-default",
            "s3-plaintext",
            "s3-loopback",
            "s3-scheme-in-endpoint",
            "gcs",
            "other-store",
        ],
    )
    def test_an_object_store(self, payload: Any, facts: Any, rules: Any) -> None:
        leg = transport.store_leg(payload, target=_TARGET, settings=_HTTPFS)

        assert _facts(leg) == facts
        assert leg.kind == "storage"
        assert _PRODUCTION.findings(leg) == rules

    @pytest.mark.parametrize(
        ("source", "facts", "rules"),
        [
            (
                ParquetSource("https://data.example/x.parquet"),
                ("data.example", "tcp", *_TLS, 443),
                (),
            ),
            (
                CsvSource("http://data.example/x.csv"),
                ("data.example", "tcp", *_CLEAR, 80),
                (PLAINTEXT,),
            ),
            (
                DeltaSource("https://data.example/t"),
                ("data.example", "tcp", True, None, None, None, 443),
                (UNDETERMINED,),
            ),
            (
                ParquetSource("https://data.example:99999/x.parquet"),
                (None, "tcp", None, None, None, None, None),
                (UNDETERMINED,),
            ),
        ],
        ids=["https", "http", "delta", "port-out-of-range"],
    )
    def test_a_typed_http_source(self, source: Any, facts: Any, rules: Any) -> None:
        leg = transport.source_leg(source, target=_TARGET, settings=_HTTPFS)

        assert leg is not None
        assert _facts(leg) == facts
        assert _PRODUCTION.findings(leg) == rules

    @pytest.mark.parametrize(
        "source",
        [ParquetSource("s3://b/x.parquet"), CsvSource("/data/x.csv"), "read_csv('https://x/y')"],
        ids=["object-store", "local", "raw"],
    )
    def test_any_other_source_opens_no_leg_of_its_own(self, source: Any) -> None:
        assert transport.source_leg(source, target=_TARGET, settings=_HTTPFS) is None

    def test_an_environment_proxy_carries_the_leg(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("HTTPS_PROXY", "http://proxy.example:3128")
        leg = transport.store_leg(_s3(endpoint="localhost:9000"), target=_TARGET, settings=_HTTPFS)

        assert (leg.proxied, leg.channel) == (True, "tcp")

    @pytest.mark.parametrize(
        ("env", "host", "facts", "rules"),
        [
            (
                {},
                "meta.example",
                ("meta.example", "tcp", None, False, False, TlsFloor.TLS1_2, 5432),
                (CHAIN_OFF, HOSTNAME_OFF, UNDETERMINED),
            ),
            (
                {"PGSSLMODE": "verify-full"},
                "meta.example",
                ("meta.example", "tcp", *_TLS, 5432),
                (),
            ),
            (
                {"PGSSLMODE": "verify-full", "PGSSLMINPROTOCOLVERSION": "TLSv1.1"},
                "meta.example",
                ("meta.example", "tcp", True, True, True, TlsFloor.TLS1_1, 5432),
                (FLOOR_BELOW,),
            ),
            (
                {"PGSSLMODE": "disable"},
                "meta.example",
                ("meta.example", "tcp", *_CLEAR, 5432),
                (PLAINTEXT,),
            ),
            (
                {"PGSSLMODE": "verify-full"},
                "/var/run/postgresql",
                ("/var/run/postgresql", "unix", *_CLEAR, None),
                (LOCAL_UNDECLARED,),
            ),
            # libpq connects to PGHOSTADDR where it is set, whatever the host names.
            (
                {"PGSSLMODE": "disable", "PGHOSTADDR": "203.0.113.7"},
                "localhost",
                ("localhost", "tcp", *_CLEAR, 5432),
                (PLAINTEXT,),
            ),
            (
                {"PGSSLMODE": "disable", "PGHOSTADDR": "127.0.0.1"},
                "meta.example",
                ("meta.example", "loopback", *_CLEAR, 5432),
                (LOCAL_UNDECLARED,),
            ),
            # libpq tries each host in turn: a socket failing falls back to the network host.
            (
                {"PGSSLMODE": "verify-full"},
                "/var/run/postgresql,meta.example",
                ("/var/run/postgresql,meta.example", "tcp", *_CLEAR, 5432),
                (PLAINTEXT,),
            ),
            (
                {"PGSSLMODE": "verify-full", "PGHOSTADDR": "203.0.113.7,"},
                "meta.example,/var/run/postgresql",
                ("meta.example,/var/run/postgresql", "tcp", *_CLEAR, 5432),
                (PLAINTEXT,),
            ),
            (
                {"PGSSLMODE": "verify-full"},
                "meta.example,replica.example",
                ("meta.example,replica.example", "tcp", *_TLS, 5432),
                (),
            ),
            # On Linux, libpq reads an @-prefixed host as an abstract Unix socket.
            (
                {"PGSSLMODE": "verify-full"},
                "@pg-meta",
                ("@pg-meta", "unix", *_CLEAR, None),
                (LOCAL_UNDECLARED,),
            ),
            # A service file comes before the variables, and may set any of them.
            (
                {"PGSERVICE": "lake", "PGSSLMODE": "verify-full"},
                "meta.example",
                ("meta.example", "tcp", None, None, None, None, 5432),
                (UNDETERMINED,),
            ),
            (
                {"PGSERVICE": "lake", "PGSSLMODE": "disable"},
                "/var/run/postgresql",
                ("/var/run/postgresql", "tcp", None, None, None, None, 5432),
                (UNDETERMINED,),
            ),
        ],
        ids=[
            "prefer",
            "verify-full",
            "floor",
            "disable",
            "socket",
            "remote-hostaddr",
            "loopback-hostaddr",
            "socket-then-network",
            "hostaddr-list",
            "network-list",
            "abstract-socket",
            "service",
            "service-socket",
        ],
    )
    def test_a_ducklake_metadata_database(
        self, monkeypatch: pytest.MonkeyPatch, env: Any, host: str, facts: Any, rules: Any
    ) -> None:
        for name, value in env.items():
            monkeypatch.setenv(name, value)

        leg = transport.metadata_leg(host, 5432, target=_TARGET)

        assert _facts(leg) == facts
        assert leg.stack == "libpq"
        assert _PRODUCTION.findings(leg) == rules

    def test_no_leg_takes_a_context_forze_builds(self) -> None:
        legs = [
            transport.store_leg(_s3(), target=_TARGET, settings=_HTTPFS),
            transport.metadata_leg("meta.example", 5432, target=_TARGET),
            transport.vended_store_leg(target=_TARGET),
        ]

        assert {(leg.policy_context, leg.accepts_context) for leg in legs} == {(False, False)}
        assert _PRODUCTION.findings(legs[-1]) == (UNDETERMINED,)


# ....................... #


def _plaintext_store() -> TransportLeg:
    return transport.store_leg(
        _s3(endpoint="minio.example:9000", use_ssl=False), target=_TARGET, settings=_HTTPFS
    )


class TestWhereItIsAdmitted:
    async def test_a_refused_client_never_connects(self, monkeypatch: pytest.MonkeyPatch) -> None:
        connect = Mock()
        monkeypatch.setattr(client_module.duckdb, "connect", connect)

        with pytest.raises(CoreException) as caught:
            await DuckDbClient().initialize(extensions=("httpfs",), transport_guard=_ENFORCING)

        assert caught.value.code == TRANSPORT_REFUSED
        assert caught.value.details == {"target": "forze_duckdb:DuckDbClient", "rules": [PLAINTEXT]}
        connect.assert_not_called()

    async def test_a_leg_passed_in_is_admitted_before_connecting(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        connect = Mock()
        monkeypatch.setattr(client_module.duckdb, "connect", connect)

        with pytest.raises(CoreException) as caught:
            await DuckDbClient().initialize(
                extensions=(), transport_guard=_ENFORCING, transport_legs=(_plaintext_store(),)
            )

        assert caught.value.details == {"target": _TARGET, "rules": [PLAINTEXT]}
        connect.assert_not_called()

    @pytest.mark.parametrize(
        ("extensions", "install"), [((), True), (("json",), False)], ids=["none", "load-only"]
    )
    async def test_a_client_that_installs_nothing_opens_no_repository_leg(
        self, extensions: Any, install: bool
    ) -> None:
        client = DuckDbClient()
        await client.initialize(
            extensions=extensions, install_extensions=install, transport_guard=_ENFORCING
        )

        try:
            assert await client.health() == ("ok", True)

        finally:
            await client.close()

    async def test_a_local_extension_repository_installs_under_an_enforcing_floor(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # The default repository is plaintext and refused above; a directory opens no leg.
        connect = Mock()
        monkeypatch.setattr(client_module.duckdb, "connect", connect)
        client = DuckDbClient()
        await client.initialize(
            extensions=("httpfs",),
            connect_config={"custom_extension_repository": "/opt/duckdb/extensions"},
            transport_guard=_ENFORCING,
        )

        try:
            connect.return_value.execute.assert_any_call("INSTALL httpfs")

        finally:
            await client.close()

    @pytest.mark.parametrize("later", [None, _ENFORCING], ids=["no-guard", "enforcing"])
    async def test_a_later_call_on_a_client_that_opened_no_legs_keeps_it_open(
        self, monkeypatch: pytest.MonkeyPatch, later: TransportGuard | None
    ) -> None:
        connect = Mock(wraps=client_module.duckdb.connect)
        monkeypatch.setattr(client_module.duckdb, "connect", connect)
        client = DuckDbClient()
        await client.initialize(extensions=())

        try:
            await client.initialize(transport_guard=later)

            assert connect.call_count == 1
            assert await client.health() == ("ok", True)

        finally:
            await client.close()

    async def test_a_later_guard_judges_an_open_client_s_legs(self) -> None:
        client = DuckDbClient()
        await client.initialize(extensions=(), transport_legs=(_plaintext_store(),))

        try:
            with pytest.raises(CoreException) as caught:
                await client.initialize(
                    transport_guard=_ENFORCING, transport_target="forze_duckdb:r"
                )

            assert caught.value.details == {"target": "forze_duckdb:r", "rules": [PLAINTEXT]}

        finally:
            await client.close()

    async def test_the_step_judges_under_its_own_name(self) -> None:
        store = S3Credentials(inline=_s3(endpoint="minio.example:9000", use_ssl=False))
        step = duckdb_lifecycle_step("lake", extensions=(), object_stores=(store,))
        ctx = MagicMock()
        ctx.deps.exists.return_value = True
        ctx.deps.provide.side_effect = lambda key: (
            _ENFORCING if key.name == "transport.guard" else DuckDbClient()
        )

        with pytest.raises(CoreException) as caught:
            await step.startup(ctx)

        # httpfs, which the store needs, is installed from the default repository first.
        assert caught.value.details == {"target": "forze_duckdb:lake", "rules": [PLAINTEXT]}

    async def test_a_step_that_installs_nothing_opens_no_repository_leg(self) -> None:
        client = Mock(spec=DuckDbClient)
        client.initialize = AsyncMock()
        ctx = MagicMock()
        ctx.deps.provide.return_value = client
        step = duckdb_lifecycle_step("lake", install_extensions=False)

        await step.startup(ctx)

        assert client.initialize.await_args.kwargs["install_extensions"] is False

    async def test_loading_without_installing_meets_an_enforcing_floor(self) -> None:
        client = DuckDbClient()

        try:
            # json ships with the engine: LOAD downloads nothing.
            await client.initialize(
                ":memory:",
                extensions=("json",),
                install_extensions=False,
                transport_guard=_ENFORCING,
            )

        finally:
            await client.close()

    async def test_the_step_reads_its_typed_stores_and_sources(self) -> None:
        client = Mock(spec=DuckDbClient)
        client.initialize = AsyncMock()
        ctx = MagicMock()
        ctx.deps.exists.return_value = False
        ctx.deps.provide.return_value = client
        step = duckdb_lifecycle_step(
            "lake",
            object_stores=(
                S3Credentials(inline=_s3()),
                GcsCredentials(inline=GcsSecretPayload(key_id="k", secret=SecretStr("s"))),
            ),
            sources={
                "events": ParquetSource("https://data.example/e.parquet"),
                "local": ParquetSource("/data/x.parquet"),
                "raw": "read_csv('https://raw.example/x.csv')",
            },
            bootstrap_sql=("SET httpfs_client_implementation='httplib'",),
        )

        await step.startup(ctx)

        kwargs = client.initialize.await_args.kwargs
        legs = kwargs["transport_legs"]

        assert kwargs["transport_target"] == "forze_duckdb:lake"
        assert [(leg.host, leg.target) for leg in legs] == [
            ("data.example", "forze_duckdb:lake"),
            ("s3.amazonaws.com", "forze_duckdb:lake"),
            ("storage.googleapis.com", "forze_duckdb:lake"),
        ]
        # A statement names the client implementation, so whether one verifies is not read.
        assert {leg.verifies_chain for leg in legs} == {None}


# ....................... #


def _lake(tenant: UUID) -> LakeTenantCatalog:
    return LakeTenantCatalog(
        uri="https://catalog.example/catalog",
        warehouse="wh",
        oauth2_server_uri="https://idp.example/token",
        oauth2_scope="profile",
        storage_prefix="s3://lake/a/",
    )


def _ducklake(tenant: UUID) -> DuckLakeTenantCatalog:
    return DuckLakeTenantCatalog(
        host="meta.example", database="lakemeta", metadata_schema="t_a", data_path="s3://lake/a/"
    )


def _routed(catalog: Any, **kwargs: Any) -> RoutedDuckDbClient:
    return RoutedDuckDbClient(
        secrets=MappingSecrets(
            data={"t": json.dumps({"client_id": "id", "client_secret": "canary-31f0"})}
        ),
        secret_ref_for_tenant=lambda tenant: SecretRef(path="t"),
        tenant_provider=lambda: None,
        catalog_for_tenant=catalog,
        **kwargs,
    )


class TestTheTenantLegs:
    def test_an_iceberg_tenant_opens_the_catalog_the_idp_and_a_vended_store(self) -> None:
        creds = LakeCatalogCredentials(client_id="id", client_secret=SecretStr("s"))
        legs = _routed(_lake).transport_legs(_A, creds)

        assert [(leg.kind, leg.host, _PRODUCTION.findings(leg)) for leg in legs] == [
            ("catalog", "catalog.example", ()),
            ("identity", "idp.example", ()),
            ("storage", None, (UNDETERMINED,)),
        ]
        assert {leg.target for leg in legs} == {"forze_duckdb:RoutedDuckDbClient"}

    def test_a_ducklake_tenant_opens_its_metadata_database_and_store(self) -> None:
        creds = DuckLakeCatalogCredentials(
            user="u",
            password=SecretStr("p"),
            store=_s3(endpoint="store.example:9000", use_ssl=False),
        )
        legs = _routed(_ducklake).transport_legs(_A, creds)

        assert [(leg.kind, leg.host, leg.port) for leg in legs] == [
            ("database", "meta.example", 5432),
            ("storage", "store.example", 9000),
        ]

    async def test_a_refused_tenant_is_never_built(self, monkeypatch: pytest.MonkeyPatch) -> None:
        built = Mock()
        monkeypatch.setattr(routed_client, "DuckDbClient", built)
        routed = _routed(_lake)
        await routed.startup(transport_guard=_ENFORCING)

        try:
            with pytest.raises(CoreException) as caught:
                async with routed.client_scope(_A):
                    pass

        finally:
            await routed.close()

        assert caught.value.details == {
            "target": "forze_duckdb:RoutedDuckDbClient",
            "rules": [UNDETERMINED],
        }
        built.assert_not_called()

    async def test_a_refused_tenant_leaves_no_evidence_behind(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # The catalog and identity provider are admitted before the vended store is refused.
        monkeypatch.setattr(routed_client, "DuckDbClient", Mock())
        ttl = timedelta(minutes=15)
        ledger = InMemoryCryptoEvidenceLedger(ttl=ttl)
        crypto = CryptoPolicy(name="app/1", requirements=(), mode="report", evidence_ttl=ttl)
        guard = TransportGuard(
            policy=TransportPolicy(enforce=True),
            production=True,
            evidence=TransportEvidence(ledger=ledger, policy=crypto),
        )
        routed = _routed(_lake)
        await routed.startup(transport_guard=guard)

        try:
            for _ in range(2):
                with pytest.raises(CoreException):
                    async with routed.client_scope(_A):
                        pass

        finally:
            await routed.close()

        assert ledger.current("forze_duckdb:RoutedDuckDbClient", CryptoPurpose.TRANSPORT) is None
