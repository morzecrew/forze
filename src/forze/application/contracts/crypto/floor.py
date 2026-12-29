"""The security floor: the lowest crypto policy epoch a deployment may run, as a process holds it.

The declared witness is ``CryptoDepsModule(security_floor=N)``. The persisted witness is a record
in :func:`security_floor_spec`, a framework-owned document spec the application binds to a route
like any other. A record holds one named monotonic value: ``security_epoch``, a keyset epoch
(``keyset:<trust domain>``) or a migration floor (``migration:<scope>``). Only ``security_epoch``
carries withdrawals and recovery grants.

:class:`SecurityFloorState` is what one process holds: the highest floor it has read, the suites
withdrawn from each operation, the recovery grants in force and a revision that rises on every
raise and every new withdrawal it observes. The ciphers the crypto module builds ask it before
each operation.
"""

import threading
import weakref
from collections.abc import Iterable, Mapping
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Final, Literal, Protocol, get_args, runtime_checkable
from uuid import UUID, uuid5

import attrs
from pydantic import Field

from forze.application._logger import logger
from forze.base.crypto import SUITE_CATALOGUE
from forze.base.exceptions import CoreException, exc
from forze.base.primitives import monotonic, utcnow
from forze.domain.models import BaseDTO, Document, ReadDocument

from ..deps import DepKey
from .assurance import CryptoOperation

if TYPE_CHECKING:
    from forze.application.contracts.document import DocumentSpec
    from forze.application.contracts.inventory import SpecRegistry

# ----------------------- #

SECURITY_EPOCH: Final = "security_epoch"
"""The record holding the deployment's security epoch, its withdrawals and its grants."""

SECURITY_FLOOR_SPEC_NAME: Final = "security_floor"
"""The name of :func:`security_floor_spec`, and so of the route the application binds."""

SECURITY_FLOOR_TARGET: Final = "security_floor"
"""What the startup step covers, and the target of the finding reported when nothing does."""

DEFAULT_MAX_GRANT: Final = timedelta(hours=72)
"""The longest a recovery grant may last, unless ``CryptoDepsModule(max_grant=...)`` says
otherwise."""

MAX_REASON_LENGTH: Final = 200
"""The longest reason a raise or a grant may record."""

_MAX_NAME_LENGTH: Final = 200

FloorStatus = Literal["unread", "uninitialized", "persisted"]
"""What a process knows of the persisted witness: not read (no startup step ran), read and
absent with no declared floor, or read."""

_OPERATIONS: Final[frozenset[str]] = frozenset(get_args(CryptoOperation))

_FLOOR_NAMESPACE: Final = UUID("6a0f3c1e-8a52-5d0e-9b7c-4f1d2e3a5b60")
"""Fixed: a record's id is UUIDv5 of its name under it, so every process finds the same row."""

_KINDS: Final = ("keyset:", "migration:")

_INPUT_INVALID_CODE: Final = "core.crypto.floor_input_invalid"
_BELOW_FLOOR_CODE: Final = "core.crypto.policy_below_floor"
_READER_FLOOR_PENDING_CODE: Final = "core.crypto.reader_floor_pending"

# ....................... #


def _invalid(summary: str) -> CoreException:
    return exc.validation(summary, code=_INPUT_INVALID_CODE)


def policy_below_floor(epoch: int, floor: int) -> CoreException:
    """``configuration`` (``core.crypto.policy_below_floor``), naming both epochs only."""

    return exc.configuration(
        f"Crypto policy epoch {epoch} is below the security floor {floor}",
        code=_BELOW_FLOOR_CODE,
    )


def reader_floor_pending() -> CoreException:
    """``configuration`` (``core.crypto.reader_floor_pending``) for an issue before the
    ``crypto.reader_floor`` startup step has recorded ``migration:deployment``."""

    return exc.configuration(
        "Crypto issue attempted before the crypto.reader_floor startup step recorded "
        "migration:deployment; order issue-capable startup hooks with "
        "after=('crypto.reader_floor',)",
        code=_READER_FLOOR_PENDING_CODE,
    )


# ....................... #


def keyset_floor_name(trust_domain: str) -> str:
    """The record name of *trust_domain*'s keyset epoch: ``keyset:<trust_domain>``."""

    return check_floor_name(f"keyset:{trust_domain}")


def migration_floor_name(scope: str) -> str:
    """The record name of *scope*'s migration floor: ``migration:<scope>``."""

    return check_floor_name(f"migration:{scope}")


def check_floor_name(name: str) -> str:
    """Return *name* when it names a floor record.

    :raises CoreException: ``validation`` (``core.crypto.floor_input_invalid``) for anything
        but ``security_epoch``, ``keyset:<name>`` or ``migration:<name>`` with a non-blank name
        of at most 200 characters.
    """

    if name == SECURITY_EPOCH:
        return name

    kind = next((k for k in _KINDS if name.startswith(k)), None)

    if kind is None or not name[len(kind) :].strip() or len(name) > _MAX_NAME_LENGTH:
        raise _invalid("A floor record is security_epoch, keyset:<name> or migration:<name>")

    return name


def floor_record_id(name: str) -> UUID:
    """The id of the record named *name*: UUIDv5 of the name, the same in every process."""

    return uuid5(_FLOOR_NAMESPACE, check_floor_name(name))


def suite_pairs(mapping: Mapping[str, Iterable[str]]) -> frozenset[tuple[str, str]]:
    """``{operation: [suite, ...]}`` as ``(operation, suite)`` pairs."""

    return frozenset((op, suite) for op, suites in mapping.items() for suite in suites)


def suite_mapping(pairs: Iterable[tuple[str, str]]) -> dict[str, list[str]]:
    """``(operation, suite)`` pairs as ``{operation: [suite, ...]}``, sorted."""

    mapping: dict[str, list[str]] = {}

    for op, suite in sorted(pairs):
        mapping.setdefault(op, []).append(suite)

    return mapping


def parse_suite_pair(text: str) -> tuple[str, str]:
    """``OPERATION:SUITE`` as a pair, the operation one of ``issue``, ``read``, ``verify`` or
    ``recovery`` and the suite catalogued.

    :raises CoreException: ``validation`` (``core.crypto.floor_input_invalid``) otherwise,
        without echoing the text.
    """

    op, sep, suite = text.partition(":")

    if not sep or op not in _OPERATIONS or suite not in SUITE_CATALOGUE:
        raise _invalid(
            "A suite pair is OPERATION:SUITE, with an operation of issue, read, verify or "
            "recovery and a catalogued suite"
        )

    return op, suite


def check_reason(reason: str) -> str:
    """Return *reason* stripped when it is 1 to 200 characters.

    :raises CoreException: ``validation`` (``core.crypto.floor_input_invalid``) otherwise.
    """

    stripped = reason.strip()

    if not stripped or len(stripped) > MAX_REASON_LENGTH:
        raise _invalid(f"A security floor reason is 1 to {MAX_REASON_LENGTH} characters")

    return stripped


# ....................... #
# The record (no tenant_id: the route is deployment-wide)


class RecoveryGrant(BaseDTO):
    """An exception beside the floor: one lower policy epoch, or withdrawn pairs, until it
    expires. Written by ``forze crypto epoch grant``; nothing in forze issues one."""

    admit_epoch: int | None = None
    """The one lower policy epoch it admits, if any."""

    readmit: dict[str, list[str]] = Field(default_factory=dict[str, list[str]])
    """The withdrawn ``{operation: [suite, ...]}`` it permits again."""

    expires_at: datetime
    """When it stops counting."""

    granted_at: datetime
    """When it was written."""

    granted_by: UUID
    """The verified principal that wrote it."""

    reason: str
    """Why, as the operator gave it."""

    # ....................... #

    def live(self, now: datetime, max_grant: timedelta) -> bool:
        """Whether it counts at *now*: written no later than *now*, unexpired, and spanning no
        more than *max_grant*. A grant failing any of these is ignored, however it was
        written."""

        return (
            self.granted_at <= now < self.expires_at
            and self.expires_at - self.granted_at <= max_grant
        )


class SecurityFloorDoc(Document):
    """A named monotonic value; the document behind :class:`SecurityFloorRecord`."""

    name: str
    epoch: int = 0
    withdrawn: dict[str, list[str]] = Field(default_factory=dict[str, list[str]])
    grants: list[RecoveryGrant] = Field(default_factory=list[RecoveryGrant])
    raised_at: datetime
    raised_by: UUID | None = None
    reason: str


class SecurityFloorCreate(BaseDTO):
    """The first write of a record."""

    name: str
    epoch: int = 0
    withdrawn: dict[str, list[str]] = Field(default_factory=dict[str, list[str]])
    grants: list[RecoveryGrant] = Field(default_factory=list[RecoveryGrant])
    raised_at: datetime
    raised_by: UUID | None = None
    reason: str


class SecurityFloorUpdate(BaseDTO):
    """A later write; the name never changes."""

    epoch: int | None = None
    withdrawn: dict[str, list[str]] | None = None
    grants: list[RecoveryGrant] | None = None
    raised_at: datetime | None = None
    raised_by: UUID | None = None
    reason: str | None = None


class SecurityFloorRecord(ReadDocument):
    """One named monotonic value, as read: the security epoch with its withdrawals and grants,
    a keyset epoch, or a migration floor.

    :attr:`raised_by` is the actor's principal id, never a key or a tenant.
    """

    name: str
    epoch: int = 0
    withdrawn: dict[str, list[str]] = Field(default_factory=dict[str, list[str]])
    grants: list[RecoveryGrant] = Field(default_factory=list[RecoveryGrant])
    raised_at: datetime
    raised_by: UUID | None = None
    reason: str


if TYPE_CHECKING:
    SecurityFloorSpec = DocumentSpec[
        SecurityFloorRecord, SecurityFloorDoc, SecurityFloorCreate, SecurityFloorUpdate
    ]


def security_floor_spec() -> "SecurityFloorSpec":
    """The framework-owned document spec holding the floor records.

    Bind it to a route that is not tenant-aware, on any document backend; the startup step
    refuses a tenant-aware one. Catalogue it with :func:`security_floor_contributions`, so
    ``forze schema sql --specs`` prints its Postgres table and the startup schema check covers
    it. forze never creates the table.
    """

    # Imported here: the document contracts import this package for field encryption.
    from forze.application.contracts.document import DocumentSpec, DocumentWriteTypes

    return DocumentSpec(
        name=SECURITY_FLOOR_SPEC_NAME,
        read=SecurityFloorRecord,
        write=DocumentWriteTypes(
            domain=SecurityFloorDoc,
            create_cmd=SecurityFloorCreate,
            update_cmd=SecurityFloorUpdate,
        ),
    )


def security_floor_contributions() -> "SpecRegistry":
    """Catalogue :func:`security_floor_spec` as the framework's; merge it at assembly."""

    from forze.application.contracts.inventory import SpecRegistry, SpecSource

    return SpecRegistry().register(security_floor_spec(), source=SpecSource.FRAMEWORK)


# ....................... #


class Revocable(Protocol):
    """What a floor raise fences: a keyring."""

    def revoke(self) -> None: ...  # pragma: no cover


@runtime_checkable
class KeyringSealedStore(Protocol):
    """A document port whose store seals each row, and its own key, with the keyring.

    A floor record held there is read and written through suites the floor can withdraw, so a
    raise asks the port which before it withdraws one.
    """

    async def keyring_dependencies(self, record_id: UUID) -> frozenset[tuple[str, str]]:
        """The ``(operation, suite)`` pairs reading the row *record_id* and writing it again
        need."""
        ...  # pragma: no cover


@attrs.define(slots=True, kw_only=True, eq=False)
class SecurityFloorState:
    """The floor one process holds, and the gate its ciphers ask before each operation.

    It only ever rises: a read lower than what it holds is ignored, and a withdrawal it has
    seen stays withdrawn for the life of the process. Grants are re-read on each read, and
    each one's expiry is enforced at the first operation on the event loop past it, with no
    I/O.

    :raises CoreException: from :meth:`admit`: ``configuration``
        (``core.crypto.policy_below_floor``) while the policy is below the floor with no
        grant or (``core.crypto.reader_floor_pending``) for an issue before the
        ``crypto.reader_floor`` startup step recorded ``migration:deployment``;
        ``validation`` (``core.crypto.policy_denied``) for a withdrawn suite.
    """

    declared: int = 0
    """The declared witness, ``CryptoDepsModule(security_floor=...)``."""

    policy_epoch: int = 0
    """The epoch of the policy this process runs, ``0`` with none."""

    max_grant: timedelta = DEFAULT_MAX_GRANT
    """A grant spanning more is ignored."""

    refresh: timedelta | None = None
    """How often the persisted witness is read again; ``None`` reads it at startup only."""

    epoch: int = attrs.field(init=False, default=0)
    """The highest floor read: the maximum of the witnesses."""

    withdrawn: frozenset[tuple[str, str]] = attrs.field(init=False, factory=frozenset)
    """Every ``(operation, suite)`` withdrawn, as held."""

    grants: tuple[RecoveryGrant, ...] = attrs.field(init=False, default=())
    """The live grants last read."""

    status: FloorStatus = attrs.field(init=False, default="unread")
    """What is known of the persisted witness."""

    revision: int = attrs.field(init=False, default=0)
    """Rises by one on every observed raise of the epoch, every new withdrawal, and every grant
    whose end leaves the floor stricter. Realtime connections compare the one they were
    admitted under."""

    restricting: bool = attrs.field(init=False, default=False)
    """Whether :meth:`admit` can refuse anything: the fast path of every cipher reads this
    alone. Set while the reader-floor startup step is still pending."""

    below: bool = attrs.field(init=False, default=False)
    """The policy is below the floor and no grant admits it: every operation refuses."""

    _denied: frozenset[tuple[str, str]] = attrs.field(init=False, factory=frozenset)
    _deadline: float | None = attrs.field(init=False, default=None)
    _revocable: "weakref.WeakSet[Revocable]" = attrs.field(init=False, factory=weakref.WeakSet)
    _lock: threading.Lock = attrs.field(init=False, factory=threading.Lock, repr=False)
    _logged: set[str] = attrs.field(init=False, factory=set[str], repr=False)
    _reader_floor_required: bool = attrs.field(init=False, default=False)
    _reader_floor_recorded: bool = attrs.field(init=False, default=False)

    # ....................... #

    def __attrs_post_init__(self) -> None:
        self.epoch = self.declared

    # ....................... #

    def attach(self, revocable: Revocable) -> None:
        """Have every raise and new withdrawal revoke *revocable*; held weakly."""

        self._revocable.add(revocable)

    # ....................... #

    def _require_reader_floor(self) -> None:
        """Require the reader-floor startup step to record before any issue."""

        with self._lock:
            self._reader_floor_required = True
            self._reader_floor_recorded = False
            self.restricting = True

    # ....................... #

    def _reset_reader_floor(self) -> None:
        """Mark the reader floor unrecorded for another startup scope."""

        with self._lock:
            self._reader_floor_recorded = False
            self.restricting = self._refusals_active()

    # ....................... #

    def _record_reader_floor(self) -> None:
        """Let issues proceed after the reader-floor startup step recorded the floor."""

        with self._lock:
            self._reader_floor_recorded = True
            self.restricting = self._refusals_active()

    # ....................... #

    def _refusals_active(self) -> bool:
        return (
            self.below
            or bool(self._denied)
            or self._deadline is not None
            or (self._reader_floor_required and not self._reader_floor_recorded)
        )

    # ....................... #

    def apply(self, record: SecurityFloorRecord | None, *, now: datetime) -> None:
        """Take the startup read of the ``security_epoch`` record, ratcheting as
        :meth:`observe` does: a later startup in the same process lowers nothing it held, and
        one that finds the floor tighter than held raises :attr:`revision` and revokes every
        attached keyring, as a refresh read does.

        :raises CoreException: ``configuration``: ``core.crypto.floor_record_missing`` for no
            record under a declared floor above ``0``; ``core.crypto.policy_below_floor`` for a
            policy below the floor that no live grant admits.
        """

        with self._lock:
            held = self.status != "unread"  # a runtime scope entered again
            tightened = False

            if record is None:
                if self.declared > 0:
                    raise exc.configuration(
                        f"The security floor is declared at {self.declared}, but no "
                        "security_epoch record exists",
                        code="core.crypto.floor_record_missing",
                    )

                self.status = "uninitialized"
                logger.warning(
                    "No security floor record: the persisted floor is uninitialized until "
                    "`forze crypto epoch init` writes it"
                )

            else:
                # A runtime scope entered again keeps what the process already held.
                read = suite_pairs(record.withdrawn)
                tightened = record.epoch > self.epoch or bool(read - self.withdrawn)
                self.status = "persisted"
                self.epoch = max(self.epoch, record.epoch)
                self.withdrawn |= read
                self.grants = tuple(record.grants)

            tightened = self._recompute(now) or tightened

            if held and tightened:
                self._tighten()

            if self.below:
                raise policy_below_floor(self.policy_epoch, self.epoch)

            if self.policy_epoch < self.epoch:
                logger.warning(
                    "Crypto policy epoch %d runs below the security floor %d under a recovery "
                    "grant",
                    self.policy_epoch,
                    self.epoch,
                )

    # ....................... #

    def observe(self, record: SecurityFloorRecord | None, *, now: datetime) -> bool:
        """Take a refresh read of the ``security_epoch`` record, ratcheting.

        A missing record, a lower epoch and a smaller withdrawal set are ignored and logged
        once each. A raise, a new withdrawal or a grant's end that leaves the floor stricter
        raises :attr:`revision` and revokes every attached keyring. A policy left below the floor sets :attr:`below`; nothing raises.

        :returns: Whether the floor tightened.
        """

        with self._lock:
            if record is None:
                if self.status == "persisted":
                    self._log_once(
                        "missing", "The security floor record is gone; the floor is kept"
                    )

                if self._recompute(now):
                    self._tighten()
                    return True

                return False

            self.status = "persisted"
            read = suite_pairs(record.withdrawn)
            tightened = False

            if record.epoch > self.epoch:
                self.epoch = record.epoch
                tightened = True

            elif record.epoch < self.epoch:
                self._log_once("lower", "A security floor read is below the floor held; ignored")

            if added := read - self.withdrawn:
                self.withdrawn |= added
                tightened = True

            if self.withdrawn - read:
                self._log_once("shrunk", "A security floor read lost withdrawals; kept as held")

            self.grants = tuple(record.grants)
            tightened = self._recompute(now) or tightened

            if tightened:
                self._tighten()

            return tightened

    # ....................... #

    def admit(self, operation: CryptoOperation, suite: str | None, *, expire: bool = True) -> None:
        """Refuse *operation* under *suite* when the floor says so; the slow path of every
        cipher, reached only while :attr:`restricting`.

        A grant whose expiry has passed is dropped first, and the floor is judged again: that
        may revoke the attached keyrings, so a caller off the event loop, such as a decrypt
        snapshot in a worker thread, passes ``expire=False`` and judges the floor as held; the
        next operation on the loop drops the grant.
        """

        if expire:
            self.drop_expired()

        if operation == "issue" and self._reader_floor_required and not self._reader_floor_recorded:
            raise reader_floor_pending()

        if self.below:
            raise policy_below_floor(self.policy_epoch, self.epoch)

        if suite is not None and (operation, suite) in self._denied:
            raise exc.validation("Crypto suite not permitted", code="core.crypto.policy_denied")

    # ....................... #

    async def health(self) -> tuple[str, bool]:
        """A readiness check: not ready while the policy is below the floor with no grant."""

        self.drop_expired()

        if self.below:
            return "crypto policy below the security floor", False

        return "ok", True

    # ....................... #

    def drop_expired(self) -> None:
        """Drop a grant whose expiry has passed and judge the floor again, which may revoke the
        attached keyrings: on the event loop only, as :meth:`admit` with ``expire=True``. A
        stream calls it before each chunk, a batch read once it has warmed its keys, and a
        realtime connection's expiry check before it compares :attr:`revision`, so a grant's end
        reaches each with no other operation."""

        deadline = self._deadline

        if deadline is not None and monotonic() >= deadline:
            self._expire()

    # ....................... #

    def _expire(self) -> None:
        with self._lock:
            if self._recompute(utcnow()):
                self._tighten()

    # ....................... #

    def _recompute(self, now: datetime) -> bool:
        """Judge the floor against the grants live at *now*; whether a grant's end left it
        stricter: below the floor again, or a pair denied again."""

        denied, below = self._denied, self.below
        live = tuple(g for g in self.grants if g.live(now, self.max_grant))
        under = self.policy_epoch < self.epoch
        admitting = [g for g in live if under and g.admit_epoch == self.policy_epoch]
        readmitted = frozenset[tuple[str, str]]().union(*(suite_pairs(g.readmit) for g in live))
        applied = admitting + [g for g in live if suite_pairs(g.readmit) & self.withdrawn]

        self.grants = live
        self.below = under and not admitting
        self._denied = self.withdrawn - readmitted
        self._deadline = (
            monotonic() + min((g.expires_at - now).total_seconds() for g in applied)
            if applied
            else None
        )
        self.restricting = self._refusals_active()

        return (self.below and not below) or bool(self._denied - denied)

    # ....................... #

    def _tighten(self) -> None:
        self.revision += 1

        for revocable in tuple(self._revocable):
            revocable.revoke()

    # ....................... #

    def _log_once(self, key: str, message: str) -> None:
        if key not in self._logged:
            self._logged.add(key)
            logger.warning(message)


# ....................... #

SecurityFloorDepKey = DepKey[SecurityFloorState]("crypto.security_floor")
"""Key registering the process's :class:`SecurityFloorState`. Present only when
``CryptoDepsModule(floor_record=True)``. List it as a readiness check to report a process below
the floor as not ready."""
