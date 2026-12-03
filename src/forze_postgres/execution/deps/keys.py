"""Dependency keys for Postgres-related services."""

from forze.application.contracts.deps import DepKey

from ...kernel.catalog.introspect import PostgresIntrospector
from ...kernel.client import PostgresClientPort
from .session_settings import PostgresSessionSettings

# ----------------------- #

PostgresClientDepKey: DepKey[PostgresClientPort] = DepKey("postgres_client")
"""Key used to register a Postgres client (single-DSN or routed) in the deps container."""

PostgresIntrospectorDepKey: DepKey[PostgresIntrospector] = DepKey("postgres_introspector")
"""Key used to register the :class:`PostgresIntrospector` in the deps container."""

PostgresSessionSettingsDepKey: DepKey[PostgresSessionSettings] = DepKey("postgres_session_settings")
"""Key holding a deps module's session settings for routes with row-level security, when it
declares any."""
