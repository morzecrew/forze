"""The call checks, answer checks and hit order every rerank adapter shares."""

from collections.abc import Iterable, Sequence
from math import isfinite

from forze.base.exceptions import exc

from .ports import RerankHit
from .specs import RerankSpec

# ----------------------- #

RERANK_TOO_MANY_DOCUMENTS_CODE = "rerank_too_many_documents"
"""More documents than the spec's ``max_documents``."""

RERANK_INVALID_TOP_N_CODE = "rerank_invalid_top_n"
"""A ``top_n`` that is not an integer of at least 1."""

RERANK_REPLY_MISMATCH_CODE = "rerank_reply_mismatch"
"""A model's answer that does not hold exactly one finite score per document."""

# ....................... #


def check_rerank_call(spec: RerankSpec, documents: Sequence[str], top_n: int | None) -> None:
    """Refuse a call the spec does not allow, before any work.

    :raises CoreException: ``validation`` for a *top_n* below 1, or more documents than
        ``spec.max_documents``: never a silent truncation.
    """

    if top_n is not None and (not isinstance(top_n, int) or isinstance(top_n, bool) or top_n < 1):
        raise exc.validation(
            f"Rerank {spec.name!r}: top_n must be None or an integer of at least 1, got {top_n!r}.",
            code=RERANK_INVALID_TOP_N_CODE,
        )

    if spec.max_documents is not None and len(documents) > spec.max_documents:
        raise exc.validation(
            f"Rerank {spec.name!r} scores at most {spec.max_documents} documents in one call, "
            f"got {len(documents)}.",
            code=RERANK_TOO_MANY_DOCUMENTS_CODE,
        )


def reply_mismatch(detail: str) -> Exception:
    """The ``infrastructure`` error for a model's answer that does not fit the call."""

    return exc.infrastructure(
        f"The rerank model's answer does not fit the call: {detail}.",
        code=RERANK_REPLY_MISMATCH_CODE,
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


def checked_scores(scored: Iterable[tuple[object, object]], *, expected: int) -> list[float]:
    """``(index, score)`` pairs from a model as scores in input order.

    :param scored: The model's pairs, in any order.
    :param expected: How many documents the model was given.
    :raises CoreException: ``infrastructure``, code ``rerank_reply_mismatch``, unless every
        index from 0 to *expected* - 1 appears once with a finite number.
    """

    by_index: dict[int, float] = {}

    for index, score in scored:
        if (
            not isinstance(index, int)
            or isinstance(index, bool)
            or not 0 <= index < expected
            or index in by_index
        ):
            raise reply_mismatch(f"index {index!r} is not one of the documents, or is repeated")

        if (number := _finite(score)) is None:
            raise reply_mismatch(f"index {index} has a score that is not a finite number")

        by_index[index] = number

    if len(by_index) != expected:
        raise reply_mismatch(f"{len(by_index)} scores for {expected} documents")

    return [by_index[i] for i in range(expected)]


def rank_hits(scores: Sequence[float], *, top_n: int | None) -> list[RerankHit]:
    """Scores in input order as hits, best first and ties by index, cut to *top_n*.

    The order is applied before the cut, so which of two tied texts survives never depends
    on the order a model returned them in. *top_n* is not checked here: run
    :func:`check_rerank_call` first, as a negative value would drop hits from the end.
    """

    hits = sorted(
        (RerankHit(index, score) for index, score in enumerate(scores)),
        key=lambda hit: (-hit.score, hit.index),
    )

    return hits if top_n is None else hits[:top_n]
