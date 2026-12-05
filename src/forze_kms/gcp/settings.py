"""Connection settings for one GCP KMS client.

The thinnest settings model Forze ships, and it stays that way because the client's own
surface is: credentials come from Application Default Credentials, and the endpoint is
an address override, plaintext only for a local or explicitly named emulator.
"""

from pydantic import BaseModel

from forze.base.settings import configured_fields

from .kernel.client import GcpKmsConfig

# ----------------------- #

CLIENT_FIELDS = ("request_timeout", "allow_insecure_emulator")
"""Knobs :class:`GcpKmsSettings` forwards, by their :class:`GcpKmsConfig` name. ``None``
by default and dropped when unset, so the default lives in :class:`GcpKmsConfig`.
"""

# ....................... #


class GcpKmsSettings(BaseModel):
    """Endpoint override and client tuning for one GCP KMS client."""

    endpoint: str | None = None
    """Service address override (``host:port``), passed to
    :func:`~forze_kms.gcp.gcpkms_lifecycle_step` as its own ``endpoint`` argument rather
    than through :attr:`config` — :class:`GcpKmsConfig` has no endpoint field. A loopback
    address is a plaintext emulator; any other keeps TLS and credentials unless
    :attr:`allow_insecure_emulator` is set. Unset is the real service, reached with
    Application Default Credentials, which is why there is no credential field here at
    all."""

    request_timeout: float | None = None
    """Per-call deadline in seconds."""

    allow_insecure_emulator: bool | None = None
    """Reach a non-loopback :attr:`endpoint` as a plaintext emulator, without TLS or
    credentials. For an emulator on another host, such as a compose service."""

    # ....................... #

    @property
    def config(self) -> GcpKmsConfig:
        """The client configuration these settings describe.

        A property rather than a ``computed_field``: :class:`GcpKmsConfig` is an attrs
        class, and putting it in the serialized shape would make ``model_dump`` fail on a
        settings object that is otherwise fine.
        """

        return GcpKmsConfig(**configured_fields(self, CLIENT_FIELDS))


# ....................... #

__all__ = ["CLIENT_FIELDS", "GcpKmsSettings"]
