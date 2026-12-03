"""``EmbeddingsProviderPort`` over the OpenAI ``/v1/embeddings`` wire shape."""

from collections.abc import Mapping, Sequence
from itertools import batched
from math import isfinite
from typing import TYPE_CHECKING, Any, cast, final

import attrs
from opentelemetry import trace

from forze.application.contracts.embeddings import (
    EmbeddingInputKind,
    EmbeddingsProviderPort,
    EmbeddingsSpec,
)
from forze.application.contracts.inference import record_inference_usage
from forze.application.contracts.resolution import resolve_scoped_namespace
from forze.application.contracts.tenancy import TenancyMixin
from forze.application.integrations.inference import ensure_budget
from forze.base.exceptions import exc
from forze.base.primitives import OnceCell, remaining_time

from ..kernel import InferenceHttpClientPort
from ..protocols.generation import USAGE_INPUT_TOKENS_ATTRIBUTE, request_extras, usage_count

if TYPE_CHECKING:
    from ..execution.deps.embeddings import HttpEmbeddingsConfig

# ----------------------- #

EMBEDDINGS_PATH = "/v1/embeddings"
"""The path every OpenAI-compatible embeddings server serves; ``base_url`` leaves out ``/v1``."""

EMBEDDINGS_SHAPE_MISMATCH_CODE = "embeddings_dimension_mismatch"
"""A reply whose vectors do not fit the spec: a wrong length, a missing or repeated index."""

_BACKEND = "openai_embeddings"

# ....................... #


Vector = tuple[float, ...]

# ....................... #


def _mismatch(detail: str) -> Exception:
    return exc.infrastructure(
        f"The embeddings server's reply does not fit the request: {detail}.",
        code=EMBEDDINGS_SHAPE_MISMATCH_CODE,
    )


def _finite(value: object) -> float | None:
    """*value* as a finite float, or ``None``: a bool, a non-number, an infinity, a NaN or an
    integer too large for a float is not one."""

    if not isinstance(value, int | float) or isinstance(value, bool):
        return None

    try:
        number = float(value)

    except OverflowError:
        return None

    return number if isfinite(number) else None


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class HttpEmbeddingsAdapter(TenancyMixin, EmbeddingsProviderPort):
    """One embeddings route: group the inputs, POST each group, return vectors in input order."""

    spec: EmbeddingsSpec
    client: InferenceHttpClientPort
    config: "HttpEmbeddingsConfig"

    _model_cell: OnceCell[str] = attrs.field(
        factory=OnceCell[str],
        init=False,
        eq=False,
        repr=False,
    )

    # ....................... #

    async def _model(self) -> str:
        # A tenant-aware route with no tenant bound fails closed here.
        return await resolve_scoped_namespace(
            self.config.model,
            tenant_id=self._tenant_id_for_resolve(),
            cell=self._model_cell,
        )

    # ....................... #

    def _body(
        self,
        group: Sequence[str],
        *,
        model: str,
        input_kind: EmbeddingInputKind,
    ) -> dict[str, Any]:
        prefix = self.config.input_prefixes.get(input_kind, "")
        # The config refuses an overlap between these and the fields written below, so the
        # order of the merge decides nothing.
        body: dict[str, Any] = {
            **request_extras(self.config.extra_body),
            **request_extras(self.config.input_kind_body.get(input_kind)),
            "model": model,
            "input": [prefix + text for text in group],
            "encoding_format": "float",
        }

        if self.config.send_dimensions:
            body["dimensions"] = self.spec.dimensions

        return body

    # ....................... #

    def _vectors(self, response: Mapping[str, Any], *, expected: int) -> list[Vector]:
        """The reply's vectors in input order, by each item's ``index``, not its position."""

        data = response.get("data")

        if not isinstance(data, list):
            raise _mismatch("no data list")

        by_index: dict[int, Vector] = {}

        for item in data:
            index = item.get("index") if isinstance(item, Mapping) else None
            vector = item.get("embedding") if isinstance(item, Mapping) else None

            if not isinstance(index, int) or isinstance(index, bool):
                raise _mismatch("an item without an integer index")

            if not 0 <= index < expected or index in by_index:
                raise _mismatch(f"index {index} is out of range or repeated")

            if not isinstance(vector, list) or len(vector) != self.spec.dimensions:
                raise _mismatch(f"index {index} is not a vector of {self.spec.dimensions} numbers")

            numbers = tuple(_finite(value) for value in vector)

            if None in numbers:
                raise _mismatch(f"index {index} holds a value that is not a finite number")

            by_index[index] = cast(Vector, numbers)

        if len(by_index) != expected:
            raise _mismatch(f"{len(by_index)} vectors for {expected} inputs")

        return [by_index[i] for i in range(expected)]

    # ....................... #

    def _account(self, response: Mapping[str, Any], *, model: str) -> int:
        """Report one request's tokens to the open meters; return them for the span."""

        usage = response.get("usage")
        tokens = usage_count(usage.get("prompt_tokens")) if isinstance(usage, Mapping) else None

        if tokens is None:
            return 0

        answered = response.get("model")
        record_inference_usage(
            answered if isinstance(answered, str) and answered else model,
            input_tokens=tokens,
        )

        return tokens

    # ....................... #

    async def embed(
        self,
        texts: Sequence[str],
        *,
        input_kind: EmbeddingInputKind = "document",
    ) -> list[Vector]:
        if not texts:
            return []

        # Before the model name: resolving it can call an application's tenant resolver,
        # and a refused call promises nothing ran.
        ensure_budget(backend=_BACKEND)
        model = await self._model()
        vectors: list[Vector] = []
        tokens = 0

        try:
            for group in batched(texts, self.config.max_inputs_per_request, strict=False):
                # Per request: a fan-out spends the budget as it goes.
                ensure_budget(backend=_BACKEND)
                response = await self.client.post_json(
                    EMBEDDINGS_PATH,
                    self._body(group, model=model, input_kind=input_kind),
                    timeout=remaining_time(),
                )
                # Before decoding, so a reply that fails to decode is still counted.
                tokens += self._account(response, model=model)
                vectors.extend(self._vectors(response, expected=len(group)))

        finally:
            if tokens:
                trace.get_current_span().set_attribute(USAGE_INPUT_TOKENS_ATTRIBUTE, tokens)

        return vectors

    # ....................... #

    async def embed_one(
        self,
        text: str,
        *,
        input_kind: EmbeddingInputKind = "document",
    ) -> Vector:
        return (await self.embed([text], input_kind=input_kind))[0]
