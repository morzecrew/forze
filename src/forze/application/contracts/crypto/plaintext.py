"""Plaintext acceptance: what a decoder does with a stored or received value that is not ciphertext.

Every encrypting surface is a **source**, named ``<plane>:<name>`` from what the surface already
declares: ``fields:customers``, ``storage:avatars``, ``outbox:orders``. One deployment-wide
:class:`PlaintextAcceptance` says how each source treats a value it recognizes as *not*
ciphertext:

- ``tolerate`` (the default): the value passes, so encryption can be switched on over legacy
  data, and it is counted (:func:`plaintext_reads`) and named once per source in a warning;
- ``reject``: the value is refused with ``core.crypto.plaintext_rejected``, unless a
  :class:`LegacyPlaintext` allowance names the source.

A value a decoder recognizes as ciphertext is never governed here: it is opened or refused in
every mode. Each decoder resolves its source's :class:`PlaintextGate` once, where it resolves
its keyring, and consults it on its plaintext branch only, so a ciphertext read never touches it.
"""

from collections import Counter
from collections.abc import Iterable, Mapping
from datetime import datetime
from typing import Any, Final, Literal, Protocol, final

import attrs

from forze.application._logger import logger
from forze.base.exceptions import CoreException, exc

from ..deps import DepKey

# ----------------------- #

PLAINTEXT_REJECTED_CODE: Final = "core.crypto.plaintext_rejected"
"""The code a refused non-ciphertext value raises, on every source."""

PLAINTEXT_PLANES: Final[frozenset[str]] = frozenset(
    {
        "fields",
        "storage",
        "outbox",
        "queue",
        "stream",
        "pubsub",
        "cache",
        "idempotency",
        "snapshot",
        "durable",
        "rotating_credential",
        "temporal",
    }
)
"""The planes a source may name. A closed set, so the counter label it becomes is bounded."""

REJECT_ONLY_PLANES: Final[frozenset[str]] = frozenset({"series", "sqlite"})
"""Planes strict by construction (sealed series, sealed SQLite): every stored row is opened, so
no value can pass as plaintext and no allowance applies."""

_DECLARATION_CODE: Final = "core.crypto.plaintext_declaration"

# ....................... #


def _declaration_error(message: str) -> CoreException:
    return exc.configuration(message, code=_DECLARATION_CODE)


def _source_text(_instance: Any, attribute: Any, value: Any) -> None:
    plane, _, name = value.partition(":") if isinstance(value, str) else ("", "", "")

    if not plane.strip() or not name.strip() or (plane, name) != (plane.strip(), name.strip()):
        raise _declaration_error(
            f"LegacyPlaintext.{attribute.name} must read '<plane>:<name>', such as 'outbox:orders'."
        )


def _non_blank(_instance: Any, attribute: Any, value: Any) -> None:
    if not isinstance(value, str) or not value.strip():
        raise _declaration_error(f"LegacyPlaintext.{attribute.name} must be a non-blank string.")


def _aware(_instance: Any, attribute: Any, value: Any) -> None:
    if not isinstance(value, datetime) or value.utcoffset() is None:
        raise _declaration_error(
            f"LegacyPlaintext.{attribute.name} must be a timezone-aware datetime."
        )


def plane_of(source: str) -> str:
    """The plane of *source*: the text before its first colon."""

    return source.partition(":")[0]


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class LegacyPlaintext:
    """A dated, owned allowance for one source to keep reading legacy plaintext under ``reject``.

    A stored record never establishes its own age: a timestamp beside the value is exactly as
    writable as the value. The allowance is configuration the deployment owns instead.

    :raises CoreException: ``configuration`` (``core.crypto.plaintext_declaration``) for a
        source that does not read ``<plane>:<name>``, a naive :attr:`until`, or a blank
        :attr:`owner` or :attr:`reason`.
    """

    source: str = attrs.field(validator=_source_text)
    """``<plane>:<name>``, such as ``outbox:orders``."""

    until: datetime = attrs.field(validator=_aware)
    """Timezone-aware. The allowance lapses at the first boot after it; a running process keeps
    honoring it until it restarts."""

    owner: str = attrs.field(validator=_non_blank)
    """Who removes it."""

    reason: str = attrs.field(validator=_non_blank)
    """Why it exists."""


# ....................... #


def _allowances(value: Iterable[LegacyPlaintext]) -> tuple[LegacyPlaintext, ...]:
    if isinstance(value, LegacyPlaintext):
        return (value,)

    allowances = tuple(value)

    for allowance in allowances:
        if not isinstance(allowance, LegacyPlaintext):  # pyright: ignore[reportUnnecessaryIsInstance]
            raise _declaration_error(
                "PlaintextAcceptance.allow takes LegacyPlaintext entries only."
            )

    sources = [allowance.source for allowance in allowances]

    if len(set(sources)) != len(sources):
        raise _declaration_error("PlaintextAcceptance.allow names a source twice.")

    return allowances


def _mode(_instance: Any, _attribute: Any, value: object) -> None:
    if value not in ("tolerate", "reject"):
        raise _declaration_error("PlaintextAcceptance.default is 'tolerate' or 'reject'.")


@attrs.define(slots=True, frozen=True, kw_only=True)
class PlaintextAcceptance:
    """What every encrypting decoder of the deployment does with a value that is not ciphertext.

    It combines with a spec's own strictness (``FieldEncryption.reject_plaintext``) and the
    stricter wins: an allowance only loosens this default, never a spec that is strict itself.

    :raises CoreException: ``configuration`` (``core.crypto.plaintext_declaration``) for a
        default other than ``tolerate`` or ``reject``, or an allowance naming a source twice.
    """

    default: Literal["tolerate", "reject"] = attrs.field(default="tolerate", validator=_mode)
    """``tolerate`` passes and counts such a value; ``reject`` refuses it."""

    allow: tuple[LegacyPlaintext, ...] = attrs.field(default=(), converter=_allowances)
    """Sources that keep tolerating under ``reject``, each until its own date."""

    # ....................... #

    def in_force(self, now: datetime) -> "PlaintextAcceptance":
        """This declaration with only the allowances whose :attr:`LegacyPlaintext.until` is
        after *now*: what a process booted at *now* honors until it restarts."""

        return attrs.evolve(self, allow=tuple(a for a in self.allow if a.until > now))

    def gate(self, source: str) -> "PlaintextGate":
        """The gate for *source*: refusing under ``reject`` unless an allowance names it.

        *source*'s name is matched without surrounding whitespace, which a spec name may carry
        and an allowance's may not; the gate keeps *source* as given, for its counts and logs.
        """

        plane, _, name = source.partition(":")
        named = f"{plane}:{name.strip()}"
        rejects = self.default == "reject" and all(a.source != named for a in self.allow)

        return PlaintextGate(source=source, rejects=rejects)


# ....................... #
# Process-wide tallies by source, summed by plane when read: a tolerated read costs one dict
# update, and a source's first one is the one that logs.

_LEGACY_READS: Final[dict[str, int]] = {}
_REFUSED: Final[dict[str, int]] = {}


def _by_plane(tally: Mapping[str, int]) -> dict[str, int]:
    planes: Counter[str] = Counter()

    for source, count in list(tally.items()):
        planes[plane_of(source)] += count

    return dict(planes)


def plaintext_reads() -> tuple[Mapping[str, int], Mapping[str, int]]:
    """Tolerated and refused non-ciphertext values in this process so far, each by plane.

    :returns: ``(tolerated, refused)``, copies keyed by plane, such as ``"outbox"``.
    """

    return _by_plane(_LEGACY_READS), _by_plane(_REFUSED)


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class PlaintextGate:
    """One source's resolved mode, consulted on a decoder's plaintext branch only.

    :data:`TOLERATE` names no source: it passes every value and counts nothing, so a caller
    outside the framework that passes no gate keeps the tolerant behavior it had.
    """

    source: str | None = None
    """``<plane>:<name>``, or ``None`` for :data:`TOLERATE`."""

    rejects: bool = False
    """Whether a value that is not ciphertext is refused."""

    # ....................... #

    def admit(self) -> None:
        """Pass a value recognized as not ciphertext, or refuse it.

        A tolerated value is counted under the source's plane, and the first one of each source
        in the process logs one warning naming the source, never the value.

        :raises CoreException: ``validation`` (``core.crypto.plaintext_rejected``) when
            :attr:`rejects`.
        """

        if self.rejects:
            raise self.refuse()

        source = self.source

        if source is None:
            return

        count = _LEGACY_READS.get(source, 0) + 1
        _LEGACY_READS[source] = count

        if count == 1:
            logger.warning(
                "Source %s read a value that is not ciphertext and tolerated it; later reads "
                "are counted, not logged",
                source,
            )

    def refuse(self) -> CoreException:
        """Count one refusal under the source's plane and return the error to raise."""

        if self.source is not None:
            _REFUSED[self.source] = _REFUSED.get(self.source, 0) + 1

        return exc.validation(
            f"Source {self.source or 'unnamed'!r} refuses a value that is not ciphertext.",
            code=PLAINTEXT_REJECTED_CODE,
        )


TOLERATE: Final = PlaintextGate()
"""The gate of no source: passes every value and counts nothing."""

# ....................... #

PlaintextAcceptanceDepKey = DepKey[PlaintextAcceptance]("crypto.plaintext")
"""Key registering the deployment's :class:`PlaintextAcceptance`, as in force at boot."""


class _Deps(Protocol):
    def exists(self, key: DepKey[Any], /) -> bool: ...  # pragma: no cover

    def provide(self, key: DepKey[Any], /) -> Any: ...  # pragma: no cover


def plaintext_gate(deps: _Deps, source: str) -> PlaintextGate:
    """Resolve *source*'s gate from *deps*: ``tolerate`` when no declaration is registered.

    :param deps: The deps the decoder resolves its keyring from.
    :param source: ``<plane>:<name>``.
    """

    if not deps.exists(PlaintextAcceptanceDepKey):
        return PlaintextGate(source=source)

    acceptance: PlaintextAcceptance = deps.provide(PlaintextAcceptanceDepKey)

    return acceptance.gate(source)
