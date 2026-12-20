"""Strict key exchange in each driver forze builds a context for: the leg is admitted on a
handshake of the context the driver then runs on, and a peer that does not negotiate a permitted
hybrid group sees no application byte. Drivers that take no context from forze are refused
unless exempt. The handshake classes need a runtime that restricts groups (Python 3.15 with
OpenSSL 3.5) and are skipped on any other."""

from __future__ import annotations

import socket
import ssl
from datetime import timedelta
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID

import attrs
import httpx
import pytest
from aio_pika.exceptions import AMQPConnectionError
from aiokafka.errors import KafkaConnectionError
from gcloud.aio.storage import Storage
from pydantic import SecretStr

from forze.application.contracts.crypto import (
    CryptoPolicy,
    CryptoPurpose,
    CryptoRequirement,
    SuiteId,
)
from forze.application.contracts.secrets import SecretRef
from forze.application.contracts.tenancy.routed_client_base import RoutedTenantClientBase
from forze.application.contracts.transport import (
    KEX_UNMET,
    TRANSPORT_REFUSED,
    TlsFloor,
    TransportEvidence,
    TransportGuard,
    TransportLeg,
    TransportPolicy,
    kex_capable,
)
from forze.application.integrations.crypto import InMemoryCryptoEvidenceLedger
from forze.base.exceptions import CoreException
from forze_gcs.kernel import transport as gcs_transport
from forze_http.kernel.client import HttpClient
from forze_http.kernel.client.routed_client import RoutedHttpClient
from forze_http.kernel.client.routing_credentials import HttpRoutingCredentials
from forze_identity import _transport as identity_transport
from forze_inference.http.kernel.client import InferenceHttpClient
from forze_kafka.kernel.client import KafkaClient, KafkaConfig, RoutedKafkaClient
from forze_kafka.kernel.client import client as kafka_client_module
from forze_rabbitmq.kernel.client import RabbitMQClient, RabbitMQConfig
from forze_s3.kernel.client import S3Client
from forze_s3.kernel.client import client as s3_client_module
from tests.support.tls_peer import Pki, TlsPeer, make_pki

# ----------------------- #

needs_groups = pytest.mark.skipif(
    not kex_capable(), reason="restricting TLS groups needs Python 3.15 with OpenSSL 3.5"
)

CANARY = "canary-credential-91b4"
HYBRID = "X25519MLKEM768"


def _strict(ca_file: str | None = None, **guard: Any) -> TransportGuard:
    """A guard that refuses in production, its crypto policy holding every transport leg to
    ``x25519mlkem768``."""

    kex = CryptoRequirement(
        id="transport.kex",
        purpose=CryptoPurpose.TRANSPORT,
        permitted_suites=frozenset({SuiteId("x25519mlkem768")}),
    )
    evidence = TransportEvidence(
        ledger=InMemoryCryptoEvidenceLedger(),
        policy=CryptoPolicy(name="app/1", requirements=(kex,), mode="enforce"),
    )

    return TransportGuard(
        policy=TransportPolicy(enforce=True, ca_file=ca_file),
        production=True,
        evidence=evidence,
        **guard,
    )


def _refused(caught: pytest.ExceptionInfo[CoreException]) -> None:
    assert caught.value.code == TRANSPORT_REFUSED
    assert caught.value.details["rules"] == [KEX_UNMET]  # type: ignore[index]


@pytest.fixture(scope="module")
def pki(tmp_path_factory: pytest.TempPathFactory) -> Pki:
    return make_pki(tmp_path_factory.mktemp("pki"))


# ....................... #


class TestADriverThatTakesNoContext:
    """aiobotocore runs its own handshake: no group list can hold it, so a strict leg is refused."""

    async def test_s3_is_refused_and_opens_no_session(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        session = MagicMock()
        monkeypatch.setattr(s3_client_module.aioboto3, "Session", session)

        with pytest.raises(CoreException) as caught:
            await S3Client().initialize("https://store.example", transport_guard=_strict())

        _refused(caught)
        session.assert_not_called()

    async def test_an_exempt_target_opens(self) -> None:
        client = S3Client()

        await client.initialize(
            "https://store.example",
            "k",
            SecretStr("s"),
            transport_guard=_strict(exempt=frozenset({"forze_s3:S3Client"})),
        )
        await client.close()


@needs_groups
class TestRabbitMQ:
    """The peer speaks no AMQP: it records what a client sends after the handshake and closes."""

    async def _open(self, url: str, guard: TransportGuard) -> None:
        config = RabbitMQConfig(connect_timeout=timedelta(seconds=3))
        await RabbitMQClient().initialize(url, config=config, transport_guard=guard)

    async def test_a_hybrid_peer_hears_from_the_driver_on_the_probed_context(
        self, pki: Pki
    ) -> None:
        with (
            TlsPeer(mode="good", pki=pki, raw=True) as peer,
            pytest.raises(AMQPConnectionError),
        ):
            await self._open(f"amqps://localhost:{peer.port}/", _strict(pki.ca_file))

        assert bytes(peer.received).startswith(b"AMQP")
        assert peer.negotiated == [HYBRID, HYBRID]

    async def test_a_classical_peer_is_refused_before_a_byte(self, pki: Pki) -> None:
        with (
            TlsPeer(mode="good", pki=pki, raw=True, groups="X25519") as peer,
            pytest.raises(CoreException) as caught,
        ):
            await self._open(f"amqps://localhost:{peer.port}/", _strict(pki.ca_file))

        _refused(caught)
        assert bytes(peer.received) == b""

    async def test_a_url_that_builds_its_own_context_is_refused(self, pki: Pki) -> None:
        url = f"amqps://localhost:{{port}}/?cafile={pki.ca_file}"

        with (
            TlsPeer(mode="good", pki=pki, raw=True) as peer,
            pytest.raises(CoreException) as caught,
        ):
            await self._open(url.format(port=peer.port), _strict(pki.ca_file))

        _refused(caught)
        assert peer.accepts == 0


@needs_groups
class TestKafka:
    """The peer speaks no Kafka: it records what a client sends after the handshake and closes."""

    async def _open(self, bootstrap: str, guard: TransportGuard) -> None:
        client = KafkaClient()

        try:
            await client.initialize(
                bootstrap, config=KafkaConfig(security_protocol="SSL"), transport_guard=guard
            )

        finally:
            await client.close()

    async def test_a_hybrid_peer_hears_from_the_driver_on_the_probed_context(
        self, pki: Pki
    ) -> None:
        with (
            TlsPeer(mode="good", pki=pki, raw=True) as peer,
            pytest.raises(KafkaConnectionError),
        ):
            await self._open(f"localhost:{peer.port}", _strict(pki.ca_file))

        assert b"aiokafka" in bytes(peer.received)
        assert set(peer.negotiated) == {HYBRID}

    async def test_a_classical_peer_is_refused_before_a_byte(self, pki: Pki) -> None:
        with (
            TlsPeer(mode="good", pki=pki, raw=True, groups="X25519") as peer,
            pytest.raises(CoreException) as caught,
        ):
            await self._open(f"localhost:{peer.port}", _strict(pki.ca_file))

        _refused(caught)
        assert bytes(peer.received) == b""

    async def _open_tenant(
        self, bootstrap: str, guard: TransportGuard, config: KafkaConfig
    ) -> None:
        tenant = UUID(int=1)

        class _Secrets:
            async def resolve_str(self, ref: SecretRef) -> str:
                return bootstrap

            async def exists(self, ref: SecretRef) -> bool:
                return True

        routed = RoutedKafkaClient(
            secrets=_Secrets(),
            secret_ref_for_tenant={tenant: SecretRef(path="t")},
            tenant_provider=lambda: None,
            connection_config=config,
        )
        await routed.startup(transport_guard=guard, transport_target="forze_kafka:tenants")

        try:
            async with routed.client_scope(tenant):
                pass

        finally:
            await routed.close()

    @pytest.fixture
    def down(self) -> int:
        """A port nothing listens on."""

        with socket.socket() as unused:
            unused.bind(("127.0.0.1", 0))

            return unused.getsockname()[1]

    async def test_a_tenant_s_client_with_its_own_ca_file_is_built_and_held(self, pki: Pki) -> None:
        # A CA file beside the policy's: the pool cannot tell what the client will run on, so the
        # client's own admission settles it.
        config = KafkaConfig(security_protocol="SSL", ssl_cafile=pki.ca_file)

        with (
            TlsPeer(mode="good", pki=pki, raw=True) as peer,
            pytest.raises(KafkaConnectionError),
        ):
            await self._open_tenant(f"localhost:{peer.port}", _strict(pki.ca_file), config)

        assert b"aiokafka" in bytes(peer.received)
        assert set(peer.negotiated) == {HYBRID}

    async def test_a_bootstrap_server_that_is_down_leaves_the_next_to_admit(
        self, pki: Pki, down: int
    ) -> None:
        with (
            TlsPeer(mode="good", pki=pki, raw=True) as peer,
            pytest.raises(KafkaConnectionError),
        ):
            await self._open(f"localhost:{down},localhost:{peer.port}", _strict(pki.ca_file))

        assert b"aiokafka" in bytes(peer.received)
        assert set(peer.negotiated) == {HYBRID}

    async def test_a_tenant_s_bootstrap_server_that_is_down_leaves_the_next_to_admit(
        self, pki: Pki, down: int
    ) -> None:
        config = KafkaConfig(security_protocol="SSL")
        guard = _strict(pki.ca_file)

        with (
            TlsPeer(mode="good", pki=pki, raw=True) as peer,
            pytest.raises(KafkaConnectionError),
        ):
            await self._open_tenant(f"localhost:{down},localhost:{peer.port}", guard, config)

        assert b"aiokafka" in bytes(peer.received)
        assert set(peer.negotiated) == {HYBRID}
        # What each server showed went with the build that tried it.
        assert guard.evidence is not None
        assert guard.evidence.ledger.current("forze_kafka:tenants", CryptoPurpose.TRANSPORT) is None

    @pytest.mark.usefixtures("quiet")
    async def test_a_tenant_s_later_bootstrap_placeholders_do_not_cap_its_record(
        self, pki: Pki, down: int
    ) -> None:
        tenant = UUID(int=1)
        guard = _strict(pki.ca_file)
        servers = ""

        class _Secrets:
            async def resolve_str(self, ref: SecretRef) -> str:
                return servers

            async def exists(self, ref: SecretRef) -> bool:
                return True

        with (
            TlsPeer(mode="good", pki=pki, raw=True) as peer,
            TlsPeer(mode="good", pki=pki, raw=True) as later,
        ):
            servers = f"localhost:{down},localhost:{peer.port},localhost:{later.port}"
            routed = RoutedKafkaClient(
                secrets=_Secrets(),
                secret_ref_for_tenant={tenant: SecretRef(path="t")},
                tenant_provider=lambda: None,
                connection_config=KafkaConfig(security_protocol="SSL"),
            )
            await routed.startup(transport_guard=guard, transport_target="forze_kafka:tenants")

            try:
                async with routed.client_scope(tenant):
                    # The later server was never tried: its place must leave no fact in the fold.
                    assert self._verification(guard, "forze_kafka:tenants") == "passed"

            finally:
                await routed.close()

    @pytest.fixture
    def quiet(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """The producer and admin client start without a byte, so a client the guard admits
        opens."""

        for name in ("AIOKafkaProducer", "AIOKafkaAdminClient"):
            monkeypatch.setattr(kafka_client_module, name, MagicMock(return_value=AsyncMock()))

    @staticmethod
    def _verification(guard: TransportGuard, target: str) -> str | None:
        assert guard.evidence is not None
        record = guard.evidence.ledger.current(target, CryptoPurpose.TRANSPORT)

        return None if record is None else record.verification

    @pytest.mark.usefixtures("quiet")
    async def test_a_server_that_completed_no_handshake_leaves_no_evidence(
        self, pki: Pki, down: int
    ) -> None:
        guard = _strict(pki.ca_file)
        client = KafkaClient()

        with TlsPeer(mode="good", pki=pki, raw=True) as peer:
            await client.initialize(
                f"localhost:{down},localhost:{peer.port}",
                config=KafkaConfig(security_protocol="SSL"),
                transport_guard=guard,
            )

            try:
                assert self._verification(guard, "forze_kafka:KafkaClient") == "passed"

            finally:
                await client.close()

    # A server that handshook short of the requirement: a classical group, a certificate from
    # another CA, or one for another name.
    @pytest.mark.parametrize(
        ("mode", "groups"),
        [("good", "X25519"), ("untrusted", None), ("wrong_hostname", None)],
        ids=["classical", "untrusted", "wrong-hostname"],
    )
    @pytest.mark.usefixtures("quiet")
    async def test_a_server_that_fell_short_of_the_requirement_stays_in_the_record(
        self, pki: Pki, mode: Any, groups: str | None
    ) -> None:
        guard = _strict(pki.ca_file)
        client = KafkaClient()

        with (
            TlsPeer(mode=mode, pki=pki, raw=True, groups=groups) as short,
            TlsPeer(mode="good", pki=pki, raw=True) as peer,
        ):
            await client.initialize(
                f"localhost:{short.port},localhost:{peer.port}",
                config=KafkaConfig(security_protocol="SSL"),
                transport_guard=guard,
            )

            try:
                assert self._verification(guard, "forze_kafka:KafkaClient") == "failed"

            finally:
                await client.close()

    @pytest.mark.usefixtures("quiet")
    async def test_a_tenant_s_server_that_completed_no_handshake_leaves_no_evidence(
        self, pki: Pki, down: int
    ) -> None:
        tenant = UUID(int=1)
        guard = _strict(pki.ca_file)

        with TlsPeer(mode="good", pki=pki, raw=True) as peer:

            class _Secrets:
                async def resolve_str(self, ref: SecretRef) -> str:
                    return f"localhost:{down},localhost:{peer.port}"

                async def exists(self, ref: SecretRef) -> bool:
                    return True

            routed = RoutedKafkaClient(
                secrets=_Secrets(),
                secret_ref_for_tenant={tenant: SecretRef(path="t")},
                tenant_provider=lambda: None,
                connection_config=KafkaConfig(security_protocol="SSL"),
            )
            await routed.startup(transport_guard=guard, transport_target="forze_kafka:tenants")

            try:
                async with routed.client_scope(tenant):
                    assert self._verification(guard, "forze_kafka:tenants") == "passed"

            finally:
                await routed.close()

    @pytest.mark.usefixtures("quiet")
    async def test_a_tenant_s_refusal_names_what_its_own_probes_showed(
        self, pki: Pki, down: int
    ) -> None:
        one, two = UUID(int=1), UUID(int=2)
        servers: dict[str, str] = {}

        class _Secrets:
            async def resolve_str(self, ref: SecretRef) -> str:
                return servers[ref.path]

            async def exists(self, ref: SecretRef) -> bool:
                return True

        routed = RoutedKafkaClient(
            secrets=_Secrets(),
            secret_ref_for_tenant={one: SecretRef(path="one"), two: SecretRef(path="two")},
            tenant_provider=lambda: None,
            connection_config=KafkaConfig(security_protocol="SSL"),
        )
        await routed.startup(
            transport_guard=_strict(pki.ca_file), transport_target="forze_kafka:tenants"
        )

        try:
            with TlsPeer(mode="good", pki=pki, raw=True) as hybrid:
                with TlsPeer(mode="good", pki=pki, raw=True, groups="X25519") as classical:
                    gone = classical.port
                    servers["one"] = f"localhost:{gone},localhost:{hybrid.port}"

                    # Built on its second server; its first stays in the record, failed.
                    async with routed.client_scope(one):
                        pass

                # Nothing answers on the first tenant's failed server now.
                servers["two"] = f"localhost:{gone},localhost:{down}"

                with pytest.raises(CoreException) as caught:
                    async with routed.client_scope(two):
                        pass

        finally:
            await routed.close()

        _refused(caught)
        assert caught.value.details["servers"] == ["not_verified", "not_verified"]  # type: ignore[index]

    async def test_bootstrap_servers_none_of_which_passes_are_refused_each_named(
        self, pki: Pki, down: int
    ) -> None:
        with (
            TlsPeer(mode="good", pki=pki, raw=True, groups="X25519") as peer,
            pytest.raises(CoreException) as caught,
        ):
            await self._open(f"localhost:{down},localhost:{peer.port}", _strict(pki.ca_file))

        _refused(caught)
        # By the order listed, never by host.
        assert caught.value.details["servers"] == ["not_verified", "failed"]  # type: ignore[index]
        assert bytes(peer.received) == b""


class _Token:
    async def get(self) -> str:
        return CANARY

    async def close(self) -> None:
        return None


@needs_groups
class TestGoogleCloudStorage:
    """The storage client on the session the leg takes, as the GCS client builds it."""

    async def _list(self, api_root: str, guard: TransportGuard) -> None:
        policy = guard.policy_for("forze_gcs:peer")
        leg = gcs_transport.leg(api_root, api_is_dev=False, target="forze_gcs:peer", policy=policy)
        context = gcs_transport.context(leg, policy)
        guard.admit(leg, context=context)
        session = gcs_transport.session(context)
        storage = Storage(
            token=_Token(),  # type: ignore[arg-type]
            session=session,  # type: ignore[arg-type]
            api_root=api_root,
            api_is_dev=False,
        )

        try:
            await storage.list_objects("bucket")

        finally:
            await storage.close()

            if session is not None:
                await session.close()

    async def test_a_hybrid_peer_reads_the_bearer_on_the_probed_context(self, pki: Pki) -> None:
        with TlsPeer(mode="good", pki=pki) as peer:
            await self._list(peer.url, _strict(pki.ca_file))

        assert CANARY.encode() in peer.received
        assert peer.negotiated == [HYBRID, HYBRID]

    async def test_a_classical_peer_is_refused_before_a_byte(self, pki: Pki) -> None:
        with (
            TlsPeer(mode="good", pki=pki, groups="X25519") as peer,
            pytest.raises(CoreException) as caught,
        ):
            await self._list(peer.url, _strict(pki.ca_file))

        _refused(caught)
        assert peer.received == b""


@needs_groups
class TestTheIdentityPlane:
    """A client built per call runs on one context per target, probed once."""

    def _admit(self, url: str, guard: TransportGuard) -> ssl.SSLContext | None:
        return identity_transport.admit_url(
            url,
            target="forze_identity:jwks",
            guard=guard,
            injected=False,
            driver_default=httpx.create_ssl_context,
        )

    async def test_each_call_runs_on_the_context_its_first_admission_probed(self, pki: Pki) -> None:
        guard = _strict(pki.ca_file)

        with TlsPeer(mode="good", pki=pki) as peer:
            for _ in range(2):
                context = self._admit(peer.url, guard)

                async with httpx.AsyncClient(verify=context or True) as client:
                    await client.get(peer.url)

        # One probe, then each call's own handshake on that context.
        assert peer.negotiated == [HYBRID, HYBRID, HYBRID]

    def test_a_classical_peer_is_refused(self, pki: Pki) -> None:
        with (
            TlsPeer(mode="good", pki=pki, groups="X25519") as peer,
            pytest.raises(CoreException) as caught,
        ):
            self._admit(peer.url, _strict(pki.ca_file))

        _refused(caught)
        assert peer.received == b""


@needs_groups
class TestAnInferenceEndpoint:
    async def test_a_hybrid_peer_is_called_on_the_probed_context(self, pki: Pki) -> None:
        client = InferenceHttpClient()

        with TlsPeer(mode="good", pki=pki) as peer:
            await client.initialize(peer.url, transport_guard=_strict(pki.ca_file))

            try:
                await client.post_json("/score", {"input": CANARY})

            finally:
                await client.close()

        assert CANARY.encode() in peer.received
        assert peer.negotiated == [HYBRID, HYBRID]

    async def test_a_classical_peer_is_refused_before_a_byte(self, pki: Pki) -> None:
        with (
            TlsPeer(mode="good", pki=pki, groups="X25519") as peer,
            pytest.raises(CoreException) as caught,
        ):
            await InferenceHttpClient().initialize(peer.url, transport_guard=_strict(pki.ca_file))

        _refused(caught)
        assert peer.received == b""


@needs_groups
class TestATenantRoutedClient:
    """Each tenant's client is admitted on its own context when the pool builds it, and a refusal
    is not cached."""

    async def test_only_the_classical_tenant_is_refused_and_a_fix_recovers(self, pki: Pki) -> None:
        good, bad = UUID(int=1), UUID(int=2)

        with (
            TlsPeer(mode="good", pki=pki) as hybrid,
            TlsPeer(mode="good", pki=pki, groups="X25519") as classical,
        ):
            urls = {"good": hybrid.url, "bad": classical.url}

            class _Secrets:
                async def resolve_str(self, ref: SecretRef) -> str:
                    return f'{{"base_url": "{urls[ref.path]}"}}'

                async def exists(self, ref: SecretRef) -> bool:
                    return True

            routed = RoutedHttpClient(
                secrets=_Secrets(),
                secret_ref_for_tenant={good: SecretRef(path="good"), bad: SecretRef(path="bad")},
                tenant_provider=lambda: None,
            )
            await routed.startup(
                transport_guard=_strict(pki.ca_file), transport_target="forze_http:tenants"
            )

            try:
                async with routed.client_scope(good) as client:
                    await client.request("POST", "/", data={"k": CANARY})

                with pytest.raises(CoreException) as caught:
                    async with routed.client_scope(bad):
                        pass

                urls["bad"] = hybrid.url

                async with routed.client_scope(bad) as client:
                    await client.request("GET", "/")

            finally:
                await routed.close()

        _refused(caught)
        assert CANARY.encode() in hybrid.received
        assert classical.received == b""


@needs_groups
class TestATenantClientThatIsBuilt:
    """A built tenant client's later destinations are that tenant's sources."""

    async def test_its_request_to_another_origin_is_judged_and_goes_with_it(self, pki: Pki) -> None:
        tenant = UUID(int=1)
        guard = _strict(pki.ca_file)

        with TlsPeer(mode="good", pki=pki) as base, TlsPeer(mode="good", pki=pki) as other:

            class _Secrets:
                async def resolve_str(self, ref: SecretRef) -> str:
                    return f'{{"base_url": "{base.url}"}}'

                async def exists(self, ref: SecretRef) -> bool:
                    return True

            routed = RoutedHttpClient(
                secrets=_Secrets(),
                secret_ref_for_tenant={tenant: SecretRef(path="t")},
                tenant_provider=lambda: None,
            )
            await routed.startup(transport_guard=guard, transport_target="forze_http:tenants")

            try:
                async with routed.client_scope(tenant) as client:
                    # The response is observed as a connection of the client's own.
                    await client.request("GET", "/")
                    await client.request("POST", f"{other.url}/hook", data={"k": CANARY})

            finally:
                await routed.close()

        assert CANARY.encode() in other.received
        # Nothing the tenant's client showed outlives it.
        assert guard.evidence is not None
        assert guard.evidence.ledger.current("forze_http:tenants", CryptoPurpose.TRANSPORT) is None


@attrs.define(slots=True, kw_only=True)
class _ConfirmsAForeignLeg(RoutedTenantClientBase[Any]):
    """Builds a client that never admits, and confirms a leg its build never admitted."""

    built: Any

    async def resolve_credentials(self, tenant_id: UUID) -> str:
        return "tenant.example"

    async def initialize_client(self, tenant_id: UUID, creds: str) -> Any:
        return self.built

    async def ensure_access_fingerprint(self, tenant_id: UUID) -> None:
        self._pool.set_fingerprint(tenant_id, "tenant.example")

    def transport_leg(self, creds: Any) -> TransportLeg:
        return TransportLeg(
            target=self.leg_target,
            kind="http",
            host=creds,
            port=443,
            channel="tcp",
            encrypted=True,
            verifies_chain=True,
            verifies_hostname=True,
            min_tls=TlsFloor.TLS1_3,
            stack="python-ssl",
            policy_context=True,
            accepts_context=True,
        )

    def _admitted_legs(
        self, client: Any, legs: tuple[TransportLeg, ...]
    ) -> tuple[TransportLeg, ...]:
        return (attrs.evolve(legs[0], host="elsewhere.example"),)


class TestATenantClientConfirmedOnALegItsBuildNeverAdmitted:
    """The pool confirms only what the build admitted, on any runtime."""

    async def test_it_is_refused_and_closed(self) -> None:
        built = MagicMock(close=AsyncMock())
        tenant = UUID(int=1)
        routed = _ConfirmsAForeignLeg(
            built=built,
            secrets=MagicMock(),
            secret_ref_for_tenant={tenant: SecretRef(path="t")},
            tenant_provider=lambda: None,
        )
        await routed.startup(transport_guard=_strict(), transport_target="forze_http:tenants")

        try:
            with pytest.raises(CoreException) as caught:
                async with routed.client_scope(tenant):
                    pass

        finally:
            await routed.close()

        assert caught.value.kind == "internal"
        built.close.assert_awaited_once()


class TestATenantClientThatNeverAdmits:
    """The pool confirms its tenant's source after the build, on any runtime."""

    # A client whose close raises still leaves the refusal as what the caller hears.
    @pytest.mark.parametrize(
        "closing", [None, RuntimeError("close failed")], ids=["closes", "close_raises"]
    )
    async def test_it_is_refused_and_closed(self, closing: Exception | None) -> None:
        built = MagicMock(close=AsyncMock(side_effect=closing))

        class _Unadmitted(RoutedHttpClient):
            async def initialize_client(
                self, tenant_id: UUID, creds: HttpRoutingCredentials
            ) -> HttpClient:
                return cast(HttpClient, built)

        class _Secrets:
            async def resolve_str(self, ref: SecretRef) -> str:
                return '{"base_url": "https://tenant.example"}'

            async def exists(self, ref: SecretRef) -> bool:
                return True

        tenant = UUID(int=1)
        routed = _Unadmitted(
            secrets=_Secrets(),
            secret_ref_for_tenant={tenant: SecretRef(path="t")},
            tenant_provider=lambda: None,
        )
        await routed.startup(transport_guard=_strict(), transport_target="forze_http:tenants")

        try:
            with pytest.raises(CoreException) as caught:
                async with routed.client_scope(tenant):
                    pass

        finally:
            await routed.close()

        _refused(caught)
        built.close.assert_awaited_once()
