"""Authn operation-plan hooks."""

from .plans import AuthnRequired, RecentAuthRequired

# ----------------------- #

__all__ = [
    "AuthnRequired",
    "RecentAuthRequired",
]
