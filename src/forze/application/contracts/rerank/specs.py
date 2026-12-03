from typing import final

import attrs

from forze.base.exceptions import exc

from ..base import BaseSpec

# ----------------------- #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class RerankSpec(BaseSpec):
    """One logical reranker; the wiring binds its name to a model."""

    max_documents: int | None = None
    """The most texts one call may score; ``None`` leaves it to the provider. At least 1."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        limit = self.max_documents

        if limit is not None and (
            not isinstance(limit, int) or isinstance(limit, bool) or limit < 1
        ):
            raise exc.configuration(
                f"RerankSpec.max_documents must be None or an integer of at least 1, got {limit!r}."
            )
