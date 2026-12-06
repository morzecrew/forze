"""The transport leg the GCP KMS client opens, read without I/O."""

from urllib.parse import urlsplit

from forze.application.contracts.transport import Channel, TlsFloor, TransportLeg, channel_of

# ----------------------- #

_DEFAULT_HOST = "cloudkms.googleapis.com"


def leg(endpoint: str | None, *, emulator: bool, target: str) -> TransportLeg:
    """The leg to *endpoint* (``host:port``, ``unix:``, or ``None`` for GCP itself).

    The *emulator* path is an insecure gRPC channel, plaintext. Every other one is gRPC core's
    TLS: chain and hostname verified against its roots, TLS 1.2 at least, and no option here
    raises that floor.
    """

    host: str | None = _DEFAULT_HOST
    channel: Channel = "tcp"

    if endpoint is not None and endpoint.startswith("unix:"):
        host, channel = endpoint, "unix"

    elif endpoint is not None:
        try:
            host = urlsplit(f"//{endpoint}").hostname

        except ValueError:
            host = None

        channel = channel_of(host) if host else "tcp"

    return TransportLeg(
        target=target,
        kind="kms",
        host=host,
        channel=channel,
        encrypted=not emulator,
        verifies_chain=None if emulator else True,
        verifies_hostname=None if emulator else True,
        min_tls=None if emulator else TlsFloor.TLS1_2,
        stack="grpc-core",
        policy_context=False,
    )
