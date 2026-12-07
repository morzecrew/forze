"""The envelope census: a scoped tally of what each stored value a read opened was sealed under.

While a census is bound (:func:`observe_envelopes`), the decoders that open stored values record
each one: the suite and key its envelope header names, or legacy plaintext. A null value is not
counted. The hooks sit where a read already parses its envelopes:

- the field codec's decrypt pre-pass, once per batch of rows; over a key backend with a
  synchronous surface, its decode instead, once per row. A searchable value names no suite or
  key, so only one held in plaintext is counted;
- the object-storage adapter's format dispatch, once per object read, whole or streamed;
- the series codec's open, once per row;
- the sealed SQLite gateway's open, which holds each row it opens, and its read, which counts
  only the rows it returns.

Unbound, each hook costs one context-variable read. A census holds key ids, which an operator
needs to act on; it holds no plaintext.
"""

from collections import Counter
from collections.abc import Iterable, Iterator, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any, Final, final

import attrs

from forze.base.crypto import (
    MAX_CHUNK_SIZE,
    EncryptedEnvelope,
    SuiteId,
    is_chunked_envelope,
    is_envelope,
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

    surfaces: set[str] = attrs.field(factory=set[str])
    """Surfaces whose read path reported to the census, values or none."""

    synthetic: bool = False
    """Whether a reader that reported runs on a test double's key backend."""

    _readers: set[int] = attrs.field(factory=set[int], init=False, repr=False)
    _held: dict[tuple[str, Any], bytes] = attrs.field(factory=dict, init=False, repr=False)

    # ....................... #

    @property
    def observed(self) -> int:
        """Values counted, envelopes and plaintext together."""

        return self.envelopes.total() + self.plaintext.total()

    # ....................... #

    def merge(self, other: "EnvelopeCensus") -> None:
        """Add *other*'s tally to this one."""

        self.envelopes.update(other.envelopes)
        self.plaintext.update(other.plaintext)
        self.surfaces |= other.surfaces
        self.synthetic = self.synthetic or other.synthetic
        self._readers |= other._readers

    # ....................... #
    # hooks: called by the decoders, only while a census is bound

    def reader(self, surface: str, reader: object) -> None:
        """Note that *surface*'s read path, opening through *reader*, reported."""

        self.surfaces.add(surface)

        if id(reader) not in self._readers:
            self._readers.add(id(reader))
            self.synthetic = self.synthetic or _synthetic(reader)

    def fields(
        self,
        surface: str,
        envelopes: Sequence[EncryptedEnvelope],
        values: Iterable[Any],
    ) -> None:
        """Count a batch's encrypted-slot *values*, of which *envelopes* are the parsed ones."""

        present = sum(value is not None for value in values)

        for envelope in envelopes:
            self._envelope(surface, envelope.alg, envelope.key_id, envelope.key_version)

        if present > len(envelopes):
            self.plaintext[surface] += present - len(envelopes)

    def blob(self, surface: str, blob: bytes) -> None:
        """Count one stored value held whole: an envelope, a chunked stream's head, or plaintext.

        A value whose header does not parse is not counted: its read raises that error itself.
        """

        try:
            if is_chunked_envelope(blob):
                header, _ = unpack_chunked_header(blob, max_chunk_size=MAX_CHUNK_SIZE)
                self._envelope(surface, header.alg, header.key_id, header.key_version, True)

            elif is_envelope(blob):
                envelope = unpack_envelope(blob)
                self._envelope(surface, envelope.alg, envelope.key_id, envelope.key_version)

            else:
                self.plaintext[surface] += 1

        except CoreException:
            return

    def hold(self, surface: str, item: Any, blob: bytes) -> None:
        """Keep *item*'s stored value uncounted until a read returns it (:meth:`returned`).

        For a store that opens more items than a read returns: a filter or a page applied after
        the open. A value held again replaces the one held before; held values are never merged.
        """

        self._held[surface, item] = blob

    def returned(self, surface: str, items: Iterable[Any]) -> None:
        """Count the held value of each of *items*, which a read returned."""

        for item in items:
            if (blob := self._held.pop((surface, item), None)) is not None:
                self.blob(surface, blob)

    def _envelope(
        self,
        surface: str,
        alg: str,
        key_id: str,
        key_version: str | None,
        chunked: bool = False,
    ) -> None:
        entry = CensusEntry(
            surface=surface,
            suite=_suite(alg, chunked=chunked),
            key_id=key_id,
            key_version=key_version,
        )
        self.envelopes[entry] += 1


# ....................... #


@contextmanager
def observe_envelopes() -> Iterator[EnvelopeCensus]:
    """Bind a fresh census for the reads inside the block, and yield it.

    A census bound inside another collects alone: the inner block's reads reach only the inner
    census, and its owner merges it with :meth:`EnvelopeCensus.merge` if it wants them counted
    outside. A read offloaded to another thread or task sees the census only if that context was
    copied while it was bound.
    """

    census = EnvelopeCensus()
    token = _BOUND.set(census)

    try:
        yield census

    finally:
        _BOUND.reset(token)


def current_census() -> EnvelopeCensus | None:
    """The census bound for this context, or ``None``: what a decoder's hook reads."""

    return _BOUND.get()
