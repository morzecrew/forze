"""Address rules shared by the settings model, the client config and the client.

Package-private, and here rather than in any of them because each needs them and none
should depend on the others: the settings model and the config decide whether a plaintext
address is allowed, and the client has to make the assumption behind that decision true.
"""

from ipaddress import ip_address
from urllib.parse import urlsplit

# ----------------------- #


def is_loopback(hostname: str | None) -> bool:
    """Whether *hostname* names this machine, by name or by address.

    :param hostname: Host part of a URL, brackets included or not.
    :returns: ``True`` for ``localhost`` and any loopback address.
    """

    if not hostname:
        return False

    if hostname == "localhost":
        return True

    try:
        return ip_address(hostname.strip("[]")).is_loopback
    except ValueError:
        return False


# ....................... #


def checked_url(url: str) -> str:
    """*url*, or a message saying why it cannot address a Vault.

    ``https://`` to any host, or ``http://`` to a loopback one: every response Vault sends
    carries a secret and the token rides on every request, so plaintext to anything but
    this machine puts both on the wire.

    :param url: The configured Vault address.
    :returns: *url*, unchanged.
    :raises ValueError: when the URL cannot address a Vault.
    """

    parts = urlsplit(url)

    if parts.scheme not in ("http", "https"):
        raise ValueError("Vault url must start with https:// (or http:// on loopback)")

    if not parts.hostname:
        raise ValueError("Vault url must name a host")

    # `parts.port` parses lazily, so an out-of-range port would otherwise wait for the
    # client to read it and report it as its own problem.
    try:
        _ = parts.port
    except ValueError as error:
        raise ValueError("Vault url has an invalid port") from error

    if parts.scheme == "http" and not is_loopback(parts.hostname):
        raise ValueError(
            f"Vault url must be https:// for {parts.hostname} — http:// would put the "
            f"token and every secret Vault returns on the wire"
        )

    return url


# ....................... #

__all__ = ["checked_url", "is_loopback"]
