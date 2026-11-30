"""Declared shapes of the tables forze owns, their render and their diff (RFC 0080)."""

from .bookkeeping import BookkeepingBinding, bookkeeping_blocks
from .bookkeeping_diff import (
    BookkeepingCatalog,
    BookkeepingDelta,
    diff_bookkeeping,
    read_bookkeeping_catalog,
)
from .diff import (
    CatalogRelation,
    DiffOutcome,
    RelationDelta,
    diff_outcome,
    diff_relation,
    read_catalog,
    render_diff,
)
from .documents import document_shape
from .quoting import comment, qualified, quote_ident
from .render import render_sql
from .shapes import (
    BoundOwnedRelation,
    OwnedColumn,
    OwnedIndex,
    OwnedRelationShape,
    Retired,
    is_constant_default,
)

# ----------------------- #

__all__ = [
    "BookkeepingBinding",
    "BookkeepingCatalog",
    "BookkeepingDelta",
    "BoundOwnedRelation",
    "CatalogRelation",
    "DiffOutcome",
    "OwnedColumn",
    "OwnedIndex",
    "OwnedRelationShape",
    "RelationDelta",
    "Retired",
    "bookkeeping_blocks",
    "comment",
    "diff_bookkeeping",
    "diff_outcome",
    "diff_relation",
    "document_shape",
    "is_constant_default",
    "qualified",
    "quote_ident",
    "read_bookkeeping_catalog",
    "read_catalog",
    "render_diff",
    "render_sql",
]
