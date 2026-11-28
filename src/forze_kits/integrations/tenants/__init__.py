"""Per-tenant work: walk every tenant, and run a pass for each without one failure stopping it."""

from .fan_out import TenantFanOut, TenantSource, each_tenant, for_each_tenant

# ----------------------- #

__all__ = ["TenantFanOut", "TenantSource", "each_tenant", "for_each_tenant"]
