"""The envelope census: a scoped tally of what each stored value a read opened was sealed under.

While a census is bound (:func:`observe_envelopes`), the decoders that open stored values record
each one: the suite and key its envelope header names, or legacy plaintext. A null value is not
counted. The hooks sit where a read already parses its envelopes:

- the field codec's decrypt pre-pass, once per batch of rows; over a key backend with a
  synchronous surface, its decode instead, once per row. A searchable value names no suite or
  key, so only one held in plaintext is counted;
- the object-storage adapter's format dispatch, once per object read, whole or streamed;
- the series codec's open, once per row;
- the sealed SQLite gateway's open, which classifies each row it opens for its read, and that
  read, which counts only the rows it returns.

A cursor page fetched one row past its limit decodes that row with no census bound
(:func:`decode_cursor_page`): the next page returns it, and counts it there.

Unbound, each hook costs one context-variable read. A census holds key ids, which an operator
needs to act on; it holds no plaintext.
"""

from collections import Counter
from collections.abc import Awaitable, Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any, Final, Literal, final

import attrs

from forze.application.contracts.querying import resolved_cursor_limit
from forze.base.crypto import (
    MAX_CHUNK_SIZE,
    EncryptedEnvelope,
    ParsedEnvelope,
    SuiteId,
    is_chunked_envelope,
    is_envelope,
    parse_chunked_header_v2,
    parse_envelope,
    unpack_chunked_header,
    unpack_envelope,
    v1_suite,
)
from forze.base.exceptions import CoreException

# ----------------------- #

_BOUND: Final[ContextVar["EnvelopeCensus | None"]] = ContextVar(
    "forze_envelope_census", default=None
)


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class CensusEntry:
    """What one counted envelope was sealed under, on one surface."""

    surface: str
    """The surface the value was read from: a document spec, a bucket, a series."""

    suite: SuiteId | None
    """The suite its header names, or ``None`` for an AEAD label outside the catalogue."""

    key_id: str
    """The key-encryption key that wrapped its data key."""

    key_version: str | None
    """That key's version, when the backend reported one."""


# ....................... #


type Observation = CensusEntry | Literal["plaintext"] | None
"""What one stored value counts as: its envelope's entry, plaintext, or nothing, for a header
that does not parse."""


def _suite(alg: str, *, chunked: bool) -> SuiteId | None:
    try:
        return v1_suite(alg, chunked=chunked).id

    except CoreException:
        return None


def _synthetic(reader: object) -> bool:
    """Whether *reader* reports synthetic crypto evidence: a test double's key backend."""

    report = getattr(reader, "crypto_evidence", None)

    return callable(report) and any(record.synthetic for record in report())


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, eq=False)
class EnvelopeCensus:
    """The tally one :func:`observe_envelopes` scope collected."""

    envelopes: Counter[CensusEntry] = attrs.field(factory=Counter[CensusEntry])
    """Each counted envelope, by surface, suite and key."""

    plaintext: Counter[str] = attrs.field(factory=Counter[str])
    """Values in an encrypted slot that were not envelopes, by surface."""

    plaintext_ids: set[tuple[str, str]] = attrs.field(factory=set[tuple[str, str]])
    """The items holding those values, as ``(surface, id)``, where the read named the item: a
    document row's id."""

    surfaces: set[str] = attrs.field(factory=set[str])
    """Surfaces whose read path reported to the census, values or none."""

    synthetic: bool = False
    """Whether a reader that reported is a test double's: a key backend or a searchable
    fields' cipher."""

    closed: bool = attrs.field(default=False, init=False)
    """Whether its block has exited. Every change to the tally is then a no-op, so a read that
    took this census before the exit and finishes after it counts nothing."""

    _readers: set[int] = attrs.field(factory=set[int], init=False, repr=False)

    # ....................... #

    @property
    def observed(self) -> int:
        """Values counted, envelopes and plaintext together."""

        return self.envelopes.total() + self.plaintext.total()

    # ....................... #

    def merge(self, other: "EnvelopeCensus") -> None:
        """Add *other*'s tally to this one, unless this one is closed."""

        if self.closed:
            return

        self.envelopes.update(other.envelopes)
        self.plaintext.update(other.plaintext)
        self.plaintext_ids |= other.plaintext_ids
        self.surfaces |= other.surfaces
        self.synthetic = self.synthetic or other.synthetic
        self._readers |= other._readers

    # ....................... #
    # hooks: called by the decoders, only while a census is bound

    def reader(self, surface: str, reader: object) -> None:
        """Note that *surface*'s read path, opening through *reader*, reported."""

        if self.closed:
            return

        self.surfaces.add(surface)

        if id(reader) not in self._readers:
            self._readers.add(id(reader))
            self.synthetic = self.synthetic or _synthetic(reader)

    def fields(
        self,
        surface: str,
        envelopes: Sequence[EncryptedEnvelope | ParsedEnvelope],
        values: Iterable[Any],
        item: object = None,
    ) -> None:
        """Count a batch's encrypted-slot *values*, of which *envelopes* are the parsed ones.

        :param item: The id of the one item the values belong to, if the batch is one item's;
            kept in :attr:`plaintext_ids` when one of them is plaintext.
        """

        if self.closed:
            return

        present = sum(value is not None for value in values)

        for envelope in envelopes:
            if isinstance(envelope, ParsedEnvelope):
                self.envelopes[
                    CensusEntry(
                        surface=surface,
                        suite=SuiteId(envelope.suite),
                        key_id=envelope.key_id,
                        key_version=envelope.key_version,
                    )
                ] += 1
            else:
                self._envelope(surface, envelope.alg, envelope.key_id, envelope.key_version)

        if present > len(envelopes):
            self.plaintext[surface] += present - len(envelopes)

            if item is not None:
                self.plaintext_ids.add((surface, str(item)))

    def blob(self, surface: str, blob: bytes) -> None:
        """Count one stored value held whole: an envelope, a chunked stream's head, or plaintext.

        A value whose header does not parse is not counted: its read raises that error itself.
        """

        self.count(surface, classify(surface, blob))

    def count(self, surface: str, observation: Observation) -> None:
        """Count one stored value :func:`classify` judged earlier."""

        if self.closed:
            return

        if observation == "plaintext":
            self.plaintext[surface] += 1

        elif observation is not None:
            self.envelopes[observation] += 1

    def _envelope(
        self,
        surface: str,
        alg: str,
        key_id: str,
        key_version: str | None,
    ) -> None:
        self.envelopes[_entry(surface, alg, key_id, key_version)] += 1


# ....................... #


def classify(surface: str, blob: bytes) -> Observation:
    """What :meth:`EnvelopeCensus.blob` counts *blob* as, without counting it.

    For a read that opens more values than it returns: it keeps this, a few fields and not the
    value, until it knows which values it returns.
    """

    try:
        if is_chunked_envelope(blob):
            if len(blob) >= 5 and blob[4] == 2:
                h2, _ = parse_chunked_header_v2(blob, max_chunk_size=MAX_CHUNK_SIZE)
                return CensusEntry(
                    surface=surface,
                    suite=SuiteId(h2.suite),
                    key_id=h2.key_id,
                    key_version=h2.key_version,
                )

            header, _ = unpack_chunked_header(blob, max_chunk_size=MAX_CHUNK_SIZE)
            return _entry(surface, header.alg, header.key_id, header.key_version, True)

        if is_envelope(blob):
            if len(blob) >= 5 and blob[4] == 2:
                parsed = parse_envelope(blob)
                return CensusEntry(
                    surface=surface,
                    suite=SuiteId(parsed.suite),
                    key_id=parsed.key_id,
                    key_version=parsed.key_version,
                )

            envelope = unpack_envelope(blob)
            return _entry(surface, envelope.alg, envelope.key_id, envelope.key_version)

    except CoreException:
        return None

    return "plaintext"


def _entry(
    surface: str,
    alg: str,
    key_id: str,
    key_version: str | None,
    chunked: bool = False,
) -> CensusEntry:
    return CensusEntry(
        surface=surface,
        suite=_suite(alg, chunked=chunked),
        key_id=key_id,
        key_version=key_version,
    )


# ....................... #


@contextmanager
def observe_envelopes() -> Iterator[EnvelopeCensus]:
    """Bind a fresh census for the reads inside the block, and yield it.

    A census bound inside another collects alone: the inner block's reads reach only the inner
    census, and its owner merges it with :meth:`EnvelopeCensus.merge` if it wants them counted
    outside. A read offloaded to another thread or task sees the census only if that context was
    copied while it was bound, and counts only until the block exits: the census is then closed.
    A task still running reaches none, and a read that took it before the exit counts nothing.
    """

    census = EnvelopeCensus()
    token = _BOUND.set(census)

    try:
        yield census

    finally:
        census.closed = True
        _BOUND.reset(token)


def current_census() -> EnvelopeCensus | None:
    """The census bound for this context, or ``None``: what a decoder's hook reads. A closed one
    counts as none."""

    census = _BOUND.get()

    return None if census is None or census.closed else census


async def decode_cursor_page[W: Mapping[str, Any], R](
    rows: Sequence[W],
    cursor: Mapping[str, Any] | None,
    decode: Callable[[Sequence[W]], Awaitable[Sequence[R]]],
) -> list[R]:
    """Decode a cursor page's *rows* with *decode*, in the order the gateway returns them.

    A gateway fetches one row past the page's limit to learn whether another page follows; the
    page does not return that row, and the next one does. With a census bound, that row is
    decoded with none bound, so each row is counted once, on the page that returns it. A
    ``before`` page, re-reversed into ascending order, holds it first; any other page, last.
    """

    lim = resolved_cursor_limit(dict(cursor or {}))
    cut = len(rows) - lim

    if cut <= 0 or current_census() is None:
        return list(await decode(rows))

    before = (cursor or {}).get("before") is not None
    past, page = (rows[:cut], rows[cut:]) if before else (rows[lim:], rows[:lim])
    kept = list(await decode(page))
    token = _BOUND.set(None)

    try:
        extra = list(await decode(past))

    finally:
        _BOUND.reset(token)

    return [*extra, *kept] if before else [*kept, *extra]
