"""Lifecycle capability keys for Postgres integration steps."""

POSTGRES_CLIENT_CAPABILITY = "postgres.client"
"""Capability provided when the Postgres client pool is initialized."""

POSTGRES_MIGRATIONS_CAPABILITY = "postgres.migrations"
"""Capability for an application's startup step that migrates the schema to provide. forze's
schema checks run after that step, and need no step to provide it."""
