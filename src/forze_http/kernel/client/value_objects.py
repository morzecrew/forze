"""HTTP client configuration."""

from collections.abc import Iterable
from datetime import timedelta
from typing import Literal, final

import attrs

from forze.base.exceptions import exc
from forze.base.validators import require_bool_flags

# ----------------------- #


@final
@attrs.define(slots=True, frozen=True)
class RetryAfterHeader:
    """A response header in which a throttled upstream names how long to wait, beside the
    standard ``Retry-After`` — ``RetryAfterHeader("X-Lognex-Retry-After", "milliseconds")``.
    Its value is a non-negative number in :attr:`unit`."""

    name: str = attrs.field(validator=attrs.validators.min_len(1))
    """Header name, matched case-insensitively."""

    unit: Literal["seconds", "milliseconds"] = attrs.field(
        default="seconds", validator=attrs.validators.in_(("seconds", "milliseconds"))
    )
    """Unit of the header's value."""


# ....................... #


def _retry_after_header_tuple(value: Iterable[RetryAfterHeader]) -> tuple[RetryAfterHeader, ...]:
    """Typed, unlike a bare ``tuple``, so mypy reads the field's ``__init__`` parameter."""

    return tuple(value)


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class HttpConfig:
    """Connection settings for :class:`~forze_http.kernel.client.client.HttpClient`."""

    timeout: timedelta = attrs.field(default=timedelta(seconds=30))
    """HTTP client timeout."""

    follow_redirects: bool = False
    """Whether to follow redirects. Disabled by default because httpx only strips
    the ``Authorization`` header on cross-origin redirects — custom credential
    headers (e.g. ``X-API-Key`` from routing credentials or default headers) would
    otherwise be re-sent to whatever host a malicious 30x points at."""

    max_response_bytes: int | None = None
    """Cap on the in-memory response body size. ``None`` (default) keeps the
    previous unbounded behaviour. When set, a response whose ``Content-Length``
    exceeds the cap is refused before the body is read, and a chunked/unsized
    response is aborted once the accumulated body crosses the cap — so a large or
    attacker-influenced upstream cannot blow up app memory (×concurrent calls). The cap
    counts the *decoded* body, decoded a step at a time, so a small compressed body cannot
    expand past it; with a cap set the client asks only for ``gzip`` and ``deflate`` and
    refuses a response in any other content coding. A ``stream`` holds only a rejected body
    to it: an accepted one is never buffered. ``send`` — what a service transport uses —
    holds every body to it, accepted or not."""

    retry_after_headers: tuple[RetryAfterHeader, ...] = attrs.field(
        default=(), converter=_retry_after_header_tuple
    )
    """Upstream-specific headers carrying the wait a ``429`` asks for, read in order before
    ``Retry-After``; the first that parses wins. The wait is carried as ``retry_after`` on the
    ``throttled`` error, capped like ``Retry-After``. Empty (default) reads ``Retry-After``
    only."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        require_bool_flags(self, "follow_redirects")

        if self.timeout.total_seconds() <= 0:
            raise exc.configuration("Timeout must be positive")

        if self.max_response_bytes is not None and self.max_response_bytes <= 0:
            raise exc.configuration("max_response_bytes must be positive when set")
