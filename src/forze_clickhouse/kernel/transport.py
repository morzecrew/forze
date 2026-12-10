"""The transport leg clickhouse-connect opens to one server, read without I/O."""

from clickhouse_connect.driver.httputil import (  # type: ignore[import-untyped]
    check_env_proxy,  # pyright: ignore[reportUnknownVariableType]
)

from forze.application.contracts.transport import (
    TlsFloor,
    TransportLeg,
    TransportPolicy,
    channel_of,
)

from .client.value_objects import ClickHouseConfig

# ----------------------- #


def ca_cert(config: ClickHouseConfig, policy: TransportPolicy) -> str | None:
    """The policy's CA file for a ``secure`` client, which clickhouse-connect adds to the
    system's anchors; ``None`` off TLS or without one."""

    return policy.ca_file if config.secure else None


def leg(config: ClickHouseConfig, *, target: str) -> TransportLeg:
    """The leg to the server *config* names.

    ``secure`` is HTTPS on the context clickhouse-connect builds itself, Python's default
    (TLS 1.2), which verifies the chain and the hostname; it takes no context forze builds, so a
    TLS 1.3 policy floor is below the leg's. Otherwise plaintext HTTP. A proxy the environment
    names for the scheme, which the driver reads with ``NO_PROXY``, carries the leg.
    """

    secure = config.secure
    proxied = check_env_proxy("https" if secure else "http", config.host, config.port) is not None

    return TransportLeg(
        target=target,
        kind="analytics",
        host=config.host,
        channel="tcp" if proxied else channel_of(config.host),
        encrypted=secure,
        verifies_chain=True if secure else None,
        verifies_hostname=True if secure else None,
        min_tls=TlsFloor.TLS1_2 if secure else None,
        stack="python-ssl",
        policy_context=False,
        proxied=proxied,
        port=config.port,
    )
