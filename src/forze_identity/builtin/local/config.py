"""Frozen configuration models for local identity backends."""

from collections.abc import Mapping
from typing import Self, final
from uuid import UUID

import attrs

from forze.base.exceptions import exc
from forze.base.primitives import JsonDict

# ----------------------- #


def _is_utf8(key: str) -> bool:
    """Whether *key* encodes as UTF-8: a lone surrogate does not, so it can never be a key."""

    try:
        key.encode("utf-8")

    except UnicodeEncodeError:
        return False

    return True


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class LocalApiKeyEntry:
    """Principal (and optional tenant) bound to one raw API key string."""

    principal_id: UUID
    """Canonical Forze principal id."""

    tenant_id: UUID | None = attrs.field(default=None)
    """Optional tenant resolved together with this key."""


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class LocalIdentityConfig:
    """Static API-key and principal→tenant mappings loaded from env or a JSON file."""

    api_keys: Mapping[str, LocalApiKeyEntry] = attrs.field(
        factory=dict[str, LocalApiKeyEntry],
        repr=False,
    )
    """Lookup by raw API key string (constant-time compare at verify time)."""

    principal_tenants: Mapping[UUID, UUID] = attrs.field(factory=dict[UUID, UUID])
    """Principal id to tenant id (merged with inline tenant ids from api_keys at load)."""

    default_tenant_id: UUID | None = attrs.field(default=None)
    """Fallback tenant when a principal has no explicit mapping."""

    # ....................... #

    def tenant_of(self, principal_id: UUID) -> UUID | None:
        """The principal's tenant: its mapping, else one its API keys name, else the default.

        :meth:`from_mapping` folds the keys' tenants into :attr:`principal_tenants`; a config
        built directly may carry them on the keys alone, and they count the same.
        """

        tenant = self.principal_tenants.get(principal_id)

        if tenant is None:
            tenant = next(
                (
                    entry.tenant_id
                    for entry in self.api_keys.values()
                    if entry.principal_id == principal_id and entry.tenant_id is not None
                ),
                None,
            )

        return tenant if tenant is not None else self.default_tenant_id

    # ....................... #

    @property
    def maps_a_tenant(self) -> bool:
        """Whether any principal can resolve a tenant: by mapping, an API key, or default."""

        return (
            bool(self.principal_tenants)
            or self.default_tenant_id is not None
            or any(entry.tenant_id is not None for entry in self.api_keys.values())
        )

    # ....................... #

    @classmethod
    def from_mapping(cls, data: JsonDict) -> Self:
        """Build config from a plain mapping (tests and programmatic demos)."""

        raw_keys = data.get("api_keys") or {}  # type: ignore

        if not isinstance(raw_keys, Mapping):
            raise exc.configuration("api_keys must be a mapping")

        api_keys: dict[str, LocalApiKeyEntry] = {}
        principal_tenants: dict[UUID, UUID] = {}

        explicit_pt = data.get("principal_tenants") or {}  # type: ignore

        if not isinstance(explicit_pt, Mapping):
            raise exc.configuration("principal_tenants must be a mapping")

        for pid_raw, tid_raw in explicit_pt.items():  # type: ignore
            try:
                principal_tenants[UUID(str(pid_raw))] = UUID(str(tid_raw))  # type: ignore

            except ValueError as err:
                raise exc.configuration("principal_tenants must be a mapping of UUIDs") from err

        for index, (key, entry_raw) in enumerate(raw_keys.items()):  # type: ignore
            if not isinstance(key, str) or not key:
                raise exc.configuration("api_keys keys must be non-empty strings")

            # Never echo the raw key: it is secret material. Report by position.
            if not _is_utf8(key):
                raise exc.configuration(f"api_keys entry at position {index} is not valid UTF-8")

            if key in api_keys:
                raise exc.configuration(f"duplicate api_keys entry at position {index}")

            if not isinstance(entry_raw, Mapping):
                raise exc.configuration(f"api_keys entry at position {index} must be a mapping")

            try:
                principal_id = UUID(str(entry_raw["principal_id"]))  # type: ignore

            except ValueError as err:
                raise exc.configuration("principal_id must be a valid UUID") from err

            tenant_raw = entry_raw.get("tenant_id")  # type: ignore

            try:
                tenant_id = UUID(str(tenant_raw)) if tenant_raw is not None else None  # type: ignore

            except ValueError as err:
                raise exc.configuration("tenant_id must be a valid UUID") from err

            api_keys[key] = LocalApiKeyEntry(
                principal_id=principal_id,
                tenant_id=tenant_id,
            )

            if tenant_id is not None:
                principal_tenants[principal_id] = tenant_id

        default_raw = data.get("default_tenant_id")

        try:
            default_tenant_id = UUID(str(default_raw)) if default_raw is not None else None

        except ValueError as err:
            raise exc.configuration("default_tenant_id must be a valid UUID") from err

        return cls(
            api_keys=api_keys,
            principal_tenants=principal_tenants,
            default_tenant_id=default_tenant_id,
        )
