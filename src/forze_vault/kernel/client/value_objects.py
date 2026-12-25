"""Vault client configuration."""

from datetime import datetime, timedelta
from typing import final
from urllib.parse import urlsplit

import attrs
from pydantic import SecretStr

from forze.base.exceptions import exc
from forze.base.serialization.pydantic import pydantic_secret_converter
from forze_vault.kernel._logger import logger

from ..._net import checked_url, is_loopback

# ----------------------- #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class VaultTransitKeyMetadata:
    """Identity-bearing metadata of a Vault Transit key (no key material)."""

    creation_time: datetime
    """The earliest per-version creation time Vault reports for the key."""

    versions: tuple[tuple[int, datetime], ...] = ()
    """``(version, creation_time)`` for every version the key records."""


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class VaultConfig:
    """Connection and retry settings for :class:`~forze_vault.kernel.client.VaultClient`."""

    url: str
    """Vault API base URL. Must be ``https://``, except to a loopback address, which
    ``vault server -dev`` listens on — the same rule as :class:`~forze_vault.VaultSettings`."""

    token: SecretStr = attrs.field(repr=False, converter=pydantic_secret_converter)
    """Vault token used for authentication."""

    mount_point: str = "secret"
    """KV v2 mount point."""

    transit_mount: str = "transit"
    """Transit secrets-engine mount point (used for envelope key management)."""

    database_mount: str = "database"
    """Database secrets-engine mount point (used for dynamic credential leases)."""

    namespace: str | None = None
    """Optional Vault enterprise namespace."""

    verify: bool | str = True
    """``True`` to verify TLS against ``requests``' CA bundle (certifi's, or ``REQUESTS_CA_BUNDLE``), a path to verify against a
    private CA, or ``False`` to skip verification. ``False`` towards a remote host logs a
    warning when the config is built, and a production posture refuses it (target
    ``vault_client``)."""

    timeout: timedelta = timedelta(seconds=30)
    """HTTP timeout."""

    retry_total: int = 3
    """Maximum retry attempts for transient HTTP failures."""

    retry_backoff_factor: float = 0.1
    """Backoff factor between retries."""

    renew_token: bool = False
    """Periodically renew the token lease in the background.

    Renewal only *extends* the lease of a token that Vault reports as
    renewable; it cannot resurrect a token that has already expired or
    that hit its ``max_ttl`` cap. For those cases the service must be
    restarted (or the token re-issued externally) — the authentication
    check at :meth:`~forze_vault.kernel.client.VaultClient.initialize`
    is the startup guard. Non-renewable tokens (e.g. root or periodic
    service tokens managed by Vault itself) log a warning once and skip
    renewal.
    """

    renew_interval: timedelta | None = None
    """Fixed cadence between renewal calls.

    When ``None`` (default), the client renews at half the token TTL as
    reported by Vault, re-reading the TTL from each renewal response
    (renewals may be shortened by ``max_ttl``). Only used when
    :attr:`renew_token` is enabled.
    """

    # ....................... #

    @property
    def skips_tls_verification(self) -> bool:
        """Whether the client would accept any certificate from a remote Vault: :attr:`verify`
        is ``False`` and the address is not loopback."""

        return self.verify is False and not is_loopback(urlsplit(self.url).hostname)

    # ....................... #

    def __attrs_post_init__(self) -> None:
        try:
            checked_url(self.url)
        except ValueError as error:
            raise exc.configuration(str(error)) from error

        if not isinstance(self.verify, (bool, str)):
            raise exc.configuration(
                "VaultConfig: verify must be True, False or a CA bundle path, "
                f"not {type(self.verify).__name__}",
            )

        # A path, when given, must name a CA bundle.
        if isinstance(self.verify, str) and not self.verify.strip():
            raise exc.configuration("Vault verify must be True, False or a CA bundle path")

        if self.timeout.total_seconds() <= 0:
            raise exc.configuration("Timeout must be positive")

        if self.renew_interval is not None and self.renew_interval.total_seconds() <= 0:
            raise exc.configuration("Renew interval must be positive")

        if self.skips_tls_verification:
            logger.warning(
                "vault.client.unverified_tls",
                host=urlsplit(self.url).hostname,
                detail=(
                    "the Vault client accepts any certificate from a remote host; set verify "
                    "to True or to a CA bundle path outside development"
                ),
            )
