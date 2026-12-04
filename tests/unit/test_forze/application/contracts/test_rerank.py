"""Tests for forze.application.contracts.rerank."""

from __future__ import annotations

import pytest

from forze.application.contracts.rerank import RerankPort, RerankSpec
from forze.base.exceptions import CoreException
from forze.testing import context_from_modules
from forze_mock import MockDepsModule

pytestmark = pytest.mark.unit

# ----------------------- #


@pytest.mark.parametrize("limit", [0, -1, True, "3"])
def test_a_spec_cap_below_one_is_refused(limit: object) -> None:
    with pytest.raises(CoreException, match="max_documents"):
        RerankSpec(name="r", max_documents=limit)  # type: ignore[arg-type]


async def test_a_read_only_operation_may_rerank() -> None:
    ctx = context_from_modules(MockDepsModule())

    with ctx.inv_ctx.bind_read_only():
        port = ctx.rerank.model(RerankSpec(name="r"))
        hits = await port.rerank("plum", ["pear", "plum"])

    assert isinstance(port, RerankPort)
    assert [hit.index for hit in hits] == [1, 0]
