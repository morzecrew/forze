"""The transport leg the Temporal SDK opens for one server address, read without I/O."""

from urllib.parse import urlsplit

from temporalio.client import TLSConfig

from forze.application.contracts.transport import TlsFloor, TransportLeg, channel_of

# ----------------------- #


def leg(host: str, tls: bool | TLSConfig, *, target: str) -> TransportLeg:
    """The leg to the Temporal server at *host*, a ``host:port`` address.

    The SDK's Rust core runs the handshake on rustls, which verifies the chain and a name (the
    host, or the one a :class:`~temporalio.client.TLSConfig` gives) and negotiates TLS 1.2 and
    up. It takes no Python context, so a policy's CA file and floor never reach it. ``tls``
    ``False`` is plaintext. An address with a scheme is read by the SDK as a URL, a form it
    deprecates, and is undetermined.

    :param host: The server address, as :meth:`temporalio.client.Client.connect` takes it.
    :param tls: The client's TLS setting.
    :param target: What the leg is judged and exempted under.
    """

    if "://" in host:
        return TransportLeg(
            target=target,
            kind="workflow",
            host=None,
            channel="tcp",
            encrypted=None,
            verifies_chain=None,
            verifies_hostname=None,
            min_tls=None,
            stack="rust-core",
            policy_context=False,
        )

    parts = urlsplit(f"//{host}")
    encrypted = bool(tls)

    try:
        port = parts.port

    except ValueError:
        port = None

    else:
        # The SDK dials ``http://`` or ``https://`` plus the address, so a missing port is the
        # scheme's.
        port = (443 if encrypted else 80) if port is None else port

    name = parts.hostname
    verified = True if encrypted else None

    return TransportLeg(
        target=target,
        kind="workflow",
        host=name,
        channel=channel_of(name) if name else "tcp",
        encrypted=encrypted,
        verifies_chain=verified,
        verifies_hostname=verified,
        min_tls=TlsFloor.TLS1_2 if encrypted else None,
        stack="rust-core",
        policy_context=False,
        port=port,
        # No Python context reaches the Rust core, so a probe could not measure its handshake.
        accepts_context=False,
    )
