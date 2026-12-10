"""The transport leg the Firestore SDK opens, read without I/O."""

from typing import Final
from urllib.parse import urlsplit

from forze.application.contracts.transport import TlsFloor, TransportLeg, channel_of

# ----------------------- #

DEFAULT_HOST: Final = "firestore.googleapis.com"
"""The SDK's endpoint when no emulator replaces it."""


def leg(emulator_host: str | None, *, target: str) -> TransportLeg:
    """The leg to *emulator_host* (``FIRESTORE_EMULATOR_HOST``), or to :data:`DEFAULT_HOST` when
    it is ``None``.

    The SDK reaches an emulator host on an insecure gRPC channel, plaintext. The service itself is
    gRPC core's TLS: chain and hostname verified against its roots, TLS 1.2 at least, and no
    option here raises that floor or hands it a context.

    :param emulator_host: The emulator's ``host:port``, or ``None`` for the service itself.
    :param target: What the leg is judged and exempted under.
    :returns: The leg.
    """

    if emulator_host is None:
        return TransportLeg(
            target=target,
            kind="database",
            host=DEFAULT_HOST,
            channel="tcp",
            encrypted=True,
            verifies_chain=True,
            verifies_hostname=True,
            min_tls=TlsFloor.TLS1_2,
            stack="grpc-core",
            policy_context=False,
            port=443,
            accepts_context=False,
        )

    try:
        # As the emulator check reads it.
        parts = urlsplit(emulator_host if "://" in emulator_host else f"//{emulator_host}")
        host, port = parts.hostname, parts.port

    except ValueError:
        host, port = None, None

    return TransportLeg(
        target=target,
        kind="database",
        host=host,
        channel=channel_of(host) if host else "tcp",
        encrypted=False,
        verifies_chain=None,
        verifies_hostname=None,
        min_tls=None,
        stack="grpc-core",
        policy_context=False,
        port=port,
        accepts_context=False,
    )
