"""The transport leg the Yandex Cloud SDK opens for KMS, read without I/O."""

from forze.application.contracts.transport import TlsFloor, TransportLeg

# ----------------------- #

_DEFAULT_ENDPOINT = "api.cloud.yandex.net"


def leg(endpoint: str | None, *, target: str) -> TransportLeg:
    """The leg to the API *endpoint* the SDK discovers service endpoints from.

    The SDK's stubs run on secure gRPC channels unless asked for an insecure one, which forze
    never does: gRPC core's TLS, chain and hostname verified, TLS 1.2 at least. The service
    endpoints it discovers are remote hosts.
    """

    address = endpoint or _DEFAULT_ENDPOINT

    return TransportLeg(
        target=target,
        kind="kms",
        host=address.rpartition(":")[0] or address,
        channel="tcp",
        encrypted=True,
        verifies_chain=True,
        verifies_hostname=True,
        min_tls=TlsFloor.TLS1_2,
        stack="grpc-core",
        policy_context=False,
    )
