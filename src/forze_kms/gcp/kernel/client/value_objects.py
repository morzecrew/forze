from typing import final

import attrs

from forze.base.exceptions import exc

# ----------------------- #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class GcpKmsConfig:
    """GCP KMS optional configuration."""

    request_timeout: float | None = None
    """Per-call deadline in seconds (``None`` = the client library default)."""

    allow_insecure_emulator: bool = False
    """Treat a non-loopback ``endpoint`` as a plaintext emulator: no TLS and no
    credentials, with a warning at startup. A loopback or ``unix:`` endpoint is always
    treated that way; any other endpoint gets TLS and credentials unless this is set.
    Meant for an emulator on another host, such as a compose service."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        if self.request_timeout is not None and self.request_timeout <= 0:
            raise exc.configuration("Request timeout must be positive")
