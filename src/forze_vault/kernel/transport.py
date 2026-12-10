"""The transport leg the hvac client opens to Vault, read without I/O."""

import os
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


def verify_for(url: str, verify: bool | str, policy: TransportPolicy) -> bool | str:
    """*verify* with the policy's CA file filled in where it is left ``True`` and requests
    reads no CA bundle variable for *url*: it reads ``REQUESTS_CA_BUNDLE`` and
    ``CURL_CA_BUNDLE`` only where it trusts the environment, which it does not for loopback.

    :raises CoreException: ``configuration`` when the CA file it fills cannot be loaded.
    """

    if verify is not True or policy.ca_file is None:
        return verify

    try:
        host = urlsplit(url).hostname

    except ValueError:
        host = None

    if not is_loopback(host) and (
        os.environ.get("REQUESTS_CA_BUNDLE") or os.environ.get("CURL_CA_BUNDLE")
    ):
        return verify

    # requests loads the file on the first request and raises a bare OSError where it cannot.
    policy.client_context()

    return policy.ca_file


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
