"""TLS for the ``SSL`` and ``SASL_SSL`` security protocols (no broker I/O).

Every aiokafka client forze builds — producer, admin client, pooled consumer and transient
consumer — is replaced by a recorder, so the tests read the exact keyword arguments each
constructor receives.
"""

import ssl
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, ClassVar

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID

from forze.base.exceptions import CoreException, ExceptionKind

pytest.importorskip("aiokafka")

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.admin import AIOKafkaAdminClient

from forze_kafka.kernel.client import KafkaClient, KafkaConfig
from forze_kafka.kernel.client import client as client_module
from forze_kafka.settings import KafkaSettings

# ----------------------- #


class _Recorder:
    """Stands in for an aiokafka client class and records each constructor call."""

    built: ClassVar[list[tuple[str, dict[str, Any]]]] = []

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        _Recorder.built.append((type(self).__name__, kwargs))

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        return None

    async def close(self) -> None:
        return None

    def subscribe(self, **kwargs: Any) -> None:
        return None


class _Producer(_Recorder): ...


class _Admin(_Recorder): ...


class _Consumer(_Recorder): ...


@pytest.fixture
def built(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, dict[str, Any]]]:
    monkeypatch.setattr(_Recorder, "built", [])
    monkeypatch.setattr(client_module, "AIOKafkaProducer", _Producer)
    monkeypatch.setattr(client_module, "AIOKafkaAdminClient", _Admin)
    monkeypatch.setattr(client_module, "AIOKafkaConsumer", _Consumer)

    return _Recorder.built


async def _build_every_client(config: KafkaConfig) -> None:
    client = KafkaClient()
    await client.initialize("broker:9093", config=config)
    await client.get_consumer(group="g", member="m", topics=["t"])
    await client.new_transient_consumer()
    await client.close()


def _ca_file(tmp_path: Path) -> str:
    signer = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "kafka-ca.test")])
    now = datetime.now(UTC)
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(signer.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=1))
        .not_valid_after(now + timedelta(hours=1))
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .sign(signer, hashes.SHA256())
    )
    path = tmp_path / "ca.pem"
    path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))

    return str(path)


_TLS = [
    KafkaConfig(security_protocol="SSL"),
    KafkaConfig(
        security_protocol="SASL_SSL",
        sasl_mechanism="SCRAM-SHA-256",
        sasl_plain_username="app",
        sasl_plain_password="fixture-7chr",
    ),
]

# ----------------------- #


@pytest.mark.parametrize("config", _TLS, ids=["SSL", "SASL_SSL"])
async def test_tls_protocols_give_every_client_a_verified_context(
    built: list[tuple[str, dict[str, Any]]],
    config: KafkaConfig,
) -> None:
    await _build_every_client(config)

    assert [kind for kind, _ in built] == ["_Producer", "_Admin", "_Consumer", "_Consumer"]

    for kind, kwargs in built:
        context = kwargs.get("ssl_context")

        assert isinstance(context, ssl.SSLContext), kind
        assert context.verify_mode == ssl.CERT_REQUIRED, kind
        assert context.check_hostname is True, kind
        assert kwargs["security_protocol"] == config.security_protocol, kind


@pytest.mark.parametrize("config", _TLS, ids=["SSL", "SASL_SSL"])
async def test_tls_arguments_are_accepted_by_aiokafka(
    built: list[tuple[str, dict[str, Any]]],
    config: KafkaConfig,
) -> None:
    """The real constructors validate the security arguments without any network I/O."""

    await _build_every_client(config)

    real: dict[str, Any] = {
        "_Producer": AIOKafkaProducer,
        "_Admin": AIOKafkaAdminClient,
        "_Consumer": AIOKafkaConsumer,
    }

    for kind, kwargs in built:
        instance = real[kind](**kwargs)
        await (instance.close() if kind == "_Admin" else instance.stop())


async def test_tls_trusts_the_system_store_by_default(
    built: list[tuple[str, dict[str, Any]]],
) -> None:
    await _build_every_client(KafkaConfig(security_protocol="SSL"))

    system = ssl.create_default_context().cert_store_stats()

    for _, kwargs in built:
        assert kwargs["ssl_context"].cert_store_stats() == system


async def test_ssl_cafile_is_the_trusted_ca(
    built: list[tuple[str, dict[str, Any]]],
    tmp_path: Path,
) -> None:
    await _build_every_client(KafkaConfig(security_protocol="SSL", ssl_cafile=_ca_file(tmp_path)))

    for _, kwargs in built:
        context = kwargs["ssl_context"]
        subjects = [cert["subject"] for cert in context.get_ca_certs()]

        assert subjects == [((("commonName", "kafka-ca.test"),),)]
        assert context.verify_mode == ssl.CERT_REQUIRED
        assert context.check_hostname is True


@pytest.mark.parametrize(
    "config",
    [
        KafkaConfig(),
        KafkaConfig(security_protocol="SASL_PLAINTEXT", sasl_mechanism="PLAIN"),
    ],
    ids=["PLAINTEXT", "SASL_PLAINTEXT"],
)
async def test_plaintext_protocols_build_no_tls_context(
    built: list[tuple[str, dict[str, Any]]],
    config: KafkaConfig,
) -> None:
    await _build_every_client(config)

    assert built
    assert all("ssl_context" not in kwargs for _, kwargs in built)


async def test_unreadable_ssl_cafile_is_a_configuration_error(
    built: list[tuple[str, dict[str, Any]]],
    tmp_path: Path,
) -> None:
    config = KafkaConfig(security_protocol="SSL", ssl_cafile=str(tmp_path / "missing.pem"))

    with pytest.raises(CoreException, match="ssl_cafile") as caught:
        await KafkaClient().initialize("broker:9093", config=config)

    assert caught.value.kind == ExceptionKind.CONFIGURATION
    assert built == []


def test_ssl_cafile_requires_a_tls_protocol() -> None:
    with pytest.raises(CoreException, match="ssl_cafile"):
        KafkaConfig(ssl_cafile="/etc/kafka/ca.pem")


def test_settings_forward_ssl_cafile() -> None:
    config = KafkaSettings(
        bootstrap_servers=("a",),
        security_protocol="SSL",
        ssl_cafile="/etc/kafka/ca.pem",
    ).config

    assert (config.security_protocol, config.ssl_cafile) == ("SSL", "/etc/kafka/ca.pem")
