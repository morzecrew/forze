"""The transport leg the hvac client opens to Vault, read without I/O."""

from urllib.parse import urlsplit

from forze.application.contracts.transport import (
    TlsFloor,
    TransportLeg,
    TransportPolicy,
    channel_of,
    env_proxy_set,
)

from .._net import is_loopback

# ----------------------- #


def leg(url: str, verify: bool | str, *, policy: TransportPolicy, target: str) -> TransportLeg:
    """The leg to the Vault at *url*, over ``requests`` and urllib3.

    ``verify=False`` turns off chain and hostname verification; ``True`` or a CA bundle keeps
    both. urllib3's floor is TLS 1.2. Whether a policy-built context can reach this stack is
    not established, so under a TLS 1.3 policy floor the leg's floor is undetermined.
    """

    try:
        parts = urlsplit(url)
        scheme, host = parts.scheme, parts.hostname

    except ValueError:
        scheme, host = "", None

    # The session ignores the proxy environment for a loopback Vault.
    proxied = scheme in ("http", "https") and not is_loopback(host) and env_proxy_set(scheme)
    encrypted = {"https": True, "http": False}.get(scheme)
    verified = None if not encrypted else verify is not False
    min_tls: TlsFloor | None = None

    if encrypted and policy.min_tls is not TlsFloor.TLS1_3:
        min_tls = TlsFloor.TLS1_2

    return TransportLeg(
        target=target,
        kind="secrets",
        host=host,
        channel="tcp" if proxied or not host else channel_of(host),
        encrypted=encrypted,
        verifies_chain=verified,
        verifies_hostname=verified,
        min_tls=min_tls,
        stack="python-ssl",
        policy_context=False,
        proxied=proxied,
    )
