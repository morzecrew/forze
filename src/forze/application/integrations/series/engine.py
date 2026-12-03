"""The series engine: every adapter's command, query and admin ports over its rows."""

import math
import zlib
from collections import Counter
from collections.abc import Callable, Iterable, Mapping
from datetime import UTC, datetime, timedelta
from itertools import batched, pairwise
from typing import Final, Literal, final

import attrs

from forze.application.contracts.crypto import (
    BytesCipherPort,
    LockableKeyManagementPort,
    is_envelope,
)
from forze.application.contracts.series import (
    RAW_TIER,
    SERIES_POINT_EXISTS_CODE,
    SERIES_POINT_LATE_CODE,
    SERIES_POINTS_INVALID_CODE,
    SERIES_RANGE_INVALID_CODE,
    SERIES_ROW_UNREADABLE_CODE,
    SERIES_SHAPE_CHANGED_CODE,
    SERIES_STEP_UNSERVED_CODE,
    Bucket,
    CompactReport,
    SeriesAdminPort,
    SeriesCommandPort,
    SeriesQueryPort,
    SeriesReencryptReport,
    SeriesSpec,
)
from forze.base.exceptions import CoreException, exc
from forze.base.logging import Logger
from forze.base.primitives import run_cpu, utcnow

from .codec import (
    SeriesCodec,
    Summary,
    decode_canary,
    decode_rollup,
    decode_round,
    encode_canary,
    encode_rollup,
    encode_round,
    series_value,
    unopenable,
)
from .rows import CANARY_TIER, SeriesRowStore

# ----------------------- #

_logger = Logger("integrations.series")

MAX_POINTS: Final = 10_000
"""The most points one round may hold."""

MAX_KEY_LENGTH: Final = 256
"""The longest key a point may have."""

_FOREVER: Final = 2**62
"""An ``at`` past every stored row."""

_SECOND = timedelta(seconds=1)

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)

_FOLD_CHUNK: Final = 256
"""Rows a read opens before folding them in: its decoded working set stays this small."""

# ....................... #


def _seconds(at: datetime, what: str, code: str = SERIES_RANGE_INVALID_CODE) -> int:
    if at.tzinfo is None or at.utcoffset() is None:
        raise exc.validation(f"Series {what} must be an aware datetime", code=code)

    # Exact: a float timestamp, or a fixed offset with a fraction of a second, would shift
    # the second an instant falls in.
    return (at - _EPOCH) // _SECOND


# ....................... #


def _whole_second(at: datetime) -> bool:
    return not (at - _EPOCH) % _SECOND


# ....................... #


def _check_points(points: Mapping[str, float]) -> None:
    # An empty round would roll up to nothing, so no rollup row would advance past it.
    if not 0 < len(points) <= MAX_POINTS:
        raise exc.validation(
            f"A series round holds 1 to {MAX_POINTS} points",
            code=SERIES_POINTS_INVALID_CODE,
            details={"points": len(points)},
        )

    for key, value in points.items():
        if not isinstance(key, str) or not 0 < len(key) <= MAX_KEY_LENGTH:
            raise exc.validation(
                f"A series key is a non-empty string of at most {MAX_KEY_LENGTH} characters",
                code=SERIES_POINTS_INVALID_CODE,
                details={"key": str(key)[:MAX_KEY_LENGTH]},
            )

        try:
            series_value(value)

        except (TypeError, ValueError, OverflowError):
            raise exc.validation(
                "A series value is a finite, non-negative number",
                code=SERIES_POINTS_INVALID_CODE,
                details={"key": key},
            ) from None


# ....................... #


def _bucket(at: int, s: Summary, quantiles: Iterable[float], missing: int) -> Bucket:
    return Bucket(
        at=datetime.fromtimestamp(at, UTC),
        n=s.n,
        mean=s.mean,
        max=s.max,
        quantiles={q: min(s.sketch.quantile(q) or 0.0, s.max) for q in quantiles},
        missing=missing,
    )


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class SeriesEngine(SeriesCommandPort, SeriesQueryPort, SeriesAdminPort):
    """A series over *rows*: sealing, rollup, retention and reads, the same for every adapter.

    Built per resolve and cheap; the state that must outlive a resolve (the probe, the lock)
    is the store's :class:`~.rows.SeriesStoreState`.
    """

    spec: SeriesSpec
    rows: SeriesRowStore
    cipher: BytesCipherPort | None
    """The keyring; ``None`` only for a spec that does not seal."""

    lockable: LockableKeyManagementPort | None = None
    """The key backend, when it can lock: a lock makes the next call probe again."""

    _codec: SeriesCodec = attrs.field(
        init=False,
        default=attrs.Factory(
            lambda self: SeriesCodec(
                name=str(self.spec.name),
                cipher=self.cipher if self.spec.seals else None,
            ),
            takes_self=True,
        ),
    )

    # ....................... #

    def __attrs_post_init__(self) -> None:
        if self.spec.seals and self.cipher is None:
            raise exc.configuration(
                f"Series {self.spec.name!r} seals its rows (encryption="
                f"{self.spec.encryption!r}) but no keyring is wired. Register a "
                "CryptoDepsModule, or declare encryption='none'.",
                code="core.crypto.payload_cipher_missing",
            )

    # ....................... #

    async def _ready(self) -> None:
        """Open the canary once per unlock; set the store aside when it does not open."""

        state = self.rows.state
        shape = (self.spec.tiers[1:], self.spec.relative_accuracy, self.spec.seals)

        if state.probed == shape:
            return

        async with state.lock:
            if state.probed != shape:
                epoch = state.epoch
                await self._probe()

                # Keys locked while the probe ran: what it found may not hold, so probe again.
                if state.epoch == epoch:
                    state.probed = shape

    # ....................... #

    async def _probe(self) -> None:
        state = self.rows.state

        if self.lockable is not None and not state.hooked:
            self.lockable.on_lock(state.forget)
            state.hooked = True

        damage = await self.rows.verify()

        if damage is not None:
            await self._set_aside(damage)

        steps = list(self.spec.tiers[1:])
        accuracy = self.spec.relative_accuracy
        blob = await self.rows.get(CANARY_TIER, 0)

        # Rows without a canary have no recorded shape; a spec of another one would misread
        # them, so they go aside as under a canary that does not open.
        if blob is None and await self.rows.holds_rows():
            await self._set_aside("the store holds rows but no canary")

        if blob is not None:
            try:
                shape = decode_canary(await self._codec.open(CANARY_TIER, 0, blob))

            except CoreException as error:
                if not unopenable(error):
                    raise

                # A store written sealed, read by an unsealed spec, or the reverse, is sound:
                # refuse rather than set it aside, once the other encoding really is a canary.
                if self._other_encoding_is_a_canary(blob):
                    raise exc.configuration(
                        f"Series {self.spec.name!r} was created "
                        f"{'sealed' if is_envelope(blob) else 'unsealed'}; a store keeps the "
                        "encryption it was created with",
                        code=SERIES_SHAPE_CHANGED_CODE,
                        details={"spec_encryption": self.spec.encryption},
                    ) from None

                await self._set_aside(error.code)
                blob = None

            else:
                # The rows are sound; a spec of another shape would misread them, so refuse.
                if shape != (steps, accuracy):
                    raise exc.configuration(
                        f"Series {self.spec.name!r} was created with other rollup steps or "
                        "another relative_accuracy; a store keeps the shape it was created with",
                        code=SERIES_SHAPE_CHANGED_CODE,
                        details={
                            "stored": {"steps": shape[0], "relative_accuracy": shape[1]},
                            "spec": {"steps": steps, "relative_accuracy": accuracy},
                        },
                    )

        if blob is None:
            canary = await self._codec.seal(CANARY_TIER, 0, encode_canary(steps, accuracy))
            await self.rows.insert(CANARY_TIER, 0, canary)

    # ....................... #

    def _other_encoding_is_a_canary(self, blob: bytes) -> bool:
        """Whether a canary that did not open is a sound canary of the other encoding.

        A sealed one cannot be opened without the keyring, so its envelope marker decides; an
        unsealed one is decoded. A damaged canary is neither, and its store is set aside.
        """

        if not self.spec.seals:
            return is_envelope(blob)

        if is_envelope(blob):
            return False

        try:
            decode_canary(zlib.decompress(blob))

        except (zlib.error, CoreException):
            return False

        return True

    # ....................... #

    async def _set_aside(self, reason: str) -> None:
        _logger.warning(
            "Series store does not open; setting it aside and starting anew",
            series=str(self.spec.name),
            reason=reason,
        )
        await self.rows.set_aside(reason)

    # ....................... #

    async def _watermark(self, tier: int) -> int | None:
        """The end of *tier*'s newest bucket, or ``None`` when it holds nothing."""

        bounds = await self.rows.bounds(tier)

        return None if bounds is None else bounds[1] + tier

    # ....................... #

    async def append(self, at: datetime, points: Mapping[str, float]) -> None:
        second = _seconds(at, "append time", SERIES_POINTS_INVALID_CODE)
        points = dict(points)  # the round validated is the round stored, whatever the caller does
        _check_points(points)
        await self._ready()

        async with self.rows.state.lock:
            tiers = self.spec.tiers

            if len(tiers) > 1:
                watermark = await self._watermark(tiers[1])

                if watermark is not None and second < watermark:
                    raise exc.conflict(
                        "This second falls in a bucket already rolled up",
                        code=SERIES_POINT_LATE_CODE,
                        details={"series": str(self.spec.name), "at": second},
                    )

            blob = await self._codec.seal(RAW_TIER, second, encode_round(points))

            if not await self.rows.insert(RAW_TIER, second, blob):
                raise exc.conflict(
                    "The series already holds a round at this second",
                    code=SERIES_POINT_EXISTS_CODE,
                    details={"series": str(self.spec.name), "at": second},
                )

        # The round is stored: a failing compaction must not tell the caller otherwise. A
        # round stamped in the future must not advance retention, so the clock caps `now`.
        try:
            await self._compact(min(second, math.floor(utcnow().timestamp())))

        except Exception as error:
            _logger.warning(
                "Series compaction failed after an append; the next call retries it",
                series=str(self.spec.name),
                reason=repr(error),
            )

    # ....................... #

    async def compact(self, now: datetime) -> CompactReport:
        second = _seconds(now, "compaction time")
        await self._ready()

        return await self._compact(second)

    # ....................... #

    async def _compact(self, now: int) -> CompactReport:
        rolled: dict[int, int] = {}
        dropped: dict[int, int] = {}
        quarantined: dict[int, int] = {}
        tiers = self.spec.tiers

        async with self.rows.state.lock:
            for finer, tier in pairwise(tiers):
                # A coarser bucket is finished once the finer tier has rolled all of it.
                ready = None if finer == RAW_TIER else await self._watermark(finer)
                limit = (
                    now if finer == RAW_TIER else -_FOREVER if ready is None else min(now, ready)
                )
                rolled[tier] = await self._roll(finer, tier, limit, quarantined)

            for index, tier in enumerate(tiers):
                cutoff = now - self.spec.keep_of(tier)

                if index + 1 < len(tiers):
                    # Never drop what the next tier has not taken.
                    watermark = await self._watermark(tiers[index + 1])

                    if watermark is None:
                        continue

                    # Cut at a bucket boundary of the next tier, so a bucket of it that reaches
                    # past this tier's oldest row never holds a row this tier dropped.
                    cutoff = min(cutoff, watermark)
                    cutoff -= cutoff % tiers[index + 1]

                dropped[tier] = await self.rows.delete_before(tier, cutoff)

        return CompactReport(rolled=rolled, dropped=dropped, quarantined=quarantined)

    # ....................... #

    async def _roll(self, finer: int, tier: int, limit: int, quarantined: dict[int, int]) -> int:
        """Roll *finer*'s finished buckets into *tier*, at most ``catch_up``."""

        watermark = await self._watermark(tier)
        start = -_FOREVER if watermark is None else watermark
        done = 0

        while done < self.spec.catch_up:
            # The next bucket holding a row, live or already quarantined: a bucket of losses
            # alone still gets its rollup, or a later bucket's would carry the watermark past it.
            live = await self.rows.rows(finer, start, _FOREVER, limit=1)
            lost = await self.rows.quarantined(finer, start, _FOREVER, limit=1)
            seconds = [
                at
                for at in (live[0][0] if live else None, lost[0] if lost else None)
                if at is not None
            ]

            if not seconds:
                break

            bucket = min(seconds) - min(seconds) % tier

            if bucket + tier > limit:
                break

            summaries: dict[str, Summary] = {}
            missing = 0
            unreadable: list[tuple[int, CoreException]] = []

            for at, blob in await self.rows.rows(finer, bucket, bucket + tier):
                try:
                    opened = await self._codec.open(finer, at, blob)
                    missing += self._fold_row(finer, opened, summaries)

                except CoreException as error:
                    if not unopenable(error):
                        raise

                    unreadable.append((at, error))

            # The rollup, with its loss, is stored before the bad rows move aside: a step cut
            # short in between leaves them in place, and the next call counts them again. A
            # bucket whose every row went aside still gets a row, so the loss travels up.
            # Rows already moved aside, by `reencrypt` say, count too; this call's do not yet.
            missing += len(await self.rows.quarantined(finer, bucket, bucket + tier))

            if summaries or unreadable or missing:
                payload = encode_rollup(summaries, missing + len(unreadable))
                sealed = await self._codec.seal(tier, bucket, payload)
                await self.rows.insert(tier, bucket, sealed)  # a duplicate is the same row
                done += 1

            for at, failure in unreadable:
                await self._quarantine(finer, at, failure, quarantined)

            start = bucket + tier

        return done

    # ....................... #

    def _fold_row(self, tier: int, payload: bytes, into: dict[str, Summary]) -> int:
        """Fold one opened row into *into*, per key; return the rows it says went aside."""

        accuracy = self.spec.relative_accuracy
        missing = 0

        if tier == RAW_TIER:
            points = decode_round(payload)
            _check_points(points)  # an empty round never rolls up: it is damage, not silence
            parts = {
                key: Summary.of(value, relative_accuracy=accuracy) for key, value in points.items()
            }

        else:
            missing, parts = decode_rollup(payload, relative_accuracy=accuracy)

        for key, part in parts.items():
            if (current := into.get(key)) is None:
                into[key] = part

            else:
                current.merge(part)

        return missing

    # ....................... #

    async def _quarantine(
        self,
        tier: int,
        at: int,
        error: CoreException,
        counts: dict[int, int],
    ) -> bool:
        """Move a row that does not open aside; whether it was still there to move."""

        if not await self.rows.quarantine(tier, at, error.code):
            return False

        counts[tier] = counts.get(tier, 0) + 1
        _logger.warning(
            "Series row does not open; moved into the quarantine",
            series=str(self.spec.name),
            tier=tier,
            at=at,
            reason=error.code,
        )

        return True

    # ....................... #

    async def range(
        self,
        select: Callable[[str], str | None],
        start: datetime,
        end: datetime,
        step: timedelta,
    ) -> dict[str, list[Bucket]]:
        lo, hi, width = self._check_range(start, end, step)
        await self._ready()

        tiers = self.spec.tiers
        serving = [t for t in tiers if t == RAW_TIER or width % t == 0]
        fetched: list[tuple[int, int, bytes]] = []
        fold = _Fold()

        # Planning and fetching see one state: a compaction in between could roll a bucket up
        # and drop its raw rows after the plan sent the read to them.
        async with self.rows.state.lock:
            await self._refuse_unserved(serving, lo, hi, width)

            for tier, seg_start, seg_end in await self._segments(serving, lo, hi):
                fetched.extend(
                    (tier, at, blob) for at, blob in await self.rows.rows(tier, seg_start, seg_end)
                )

                for at in await self.rows.quarantined(tier, seg_start, seg_end):
                    fold.missing[at - at % width] = fold.missing.get(at - at % width, 0) + 1

        # Opened and folded a chunk at a time, so the decoded rows never all sit in memory.
        for chunk in batched(fetched, _FOLD_CHUNK, strict=False):
            opened: list[tuple[int, int, bytes]] = []

            for tier, at, blob in chunk:
                try:
                    opened.append((tier, at, await self._codec.open(tier, at, blob)))

                except CoreException as error:
                    if not unopenable(error):
                        raise

                    raise self._unreadable(tier, at, error) from None

            fold = await run_cpu(self._fold, opened, select, width, fold)

        return await run_cpu(self._buckets, fold)

    # ....................... #

    async def _segments(self, serving: list[int], lo: int, hi: int) -> list[tuple[int, int, int]]:
        """Coarse to fine: a coarser tier answers up to its watermark, finer ones the rest."""

        segments: list[tuple[int, int, int]] = []
        cursor = lo

        for tier in reversed(serving):
            if cursor >= hi:
                break

            watermark = hi if tier == RAW_TIER else await self._watermark(tier)

            if watermark is None or watermark <= cursor:
                continue

            segments.append((tier, cursor, min(hi, watermark)))
            cursor = min(hi, watermark)

        return segments

    # ....................... #

    def _check_range(self, start: datetime, end: datetime, step: timedelta) -> tuple[int, int, int]:
        lo = _seconds(start, "range start")
        hi = _seconds(end, "range end")

        if step < _SECOND or step % _SECOND:
            raise exc.validation(
                "A series step is a whole number of seconds, at least one",
                code=SERIES_RANGE_INVALID_CODE,
            )

        width = step // _SECOND

        if (
            hi <= lo
            or lo % width
            or hi % width
            or not (_whole_second(start) and _whole_second(end))
        ):
            raise exc.validation(
                "A series range ends after it starts, and both ends are multiples of the step",
                code=SERIES_RANGE_INVALID_CODE,
                details={"start": lo, "end": hi, "step": width},
            )

        if (hi - lo) // width > self.spec.max_steps:
            raise exc.validation(
                f"A series range spans at most {self.spec.max_steps} steps",
                code=SERIES_RANGE_INVALID_CODE,
                details={"steps": (hi - lo) // width},
            )

        return lo, hi, width

    # ....................... #

    async def _refuse_unserved(self, serving: list[int], lo: int, hi: int, width: int) -> None:
        """Refuse a range reaching past every serving tier into rows another tier holds.

        The serving tiers are the finest ones, and each tier is cut at a bucket boundary of the
        next, so what they dropped sits in buckets ending by their oldest row. A bucket reaching
        past it, such as the first hour after a gap longer than ``raw_keep``, holds only rounds
        they still have, and refuses nothing.
        """

        held = [b[0] for t in serving if (b := await self.rows.bounds(t)) is not None]
        reach = min(held) if held else _FOREVER

        if lo >= reach:
            return

        for tier in self.spec.tiers:
            # A bucket covers [start, start + tier): one overlapping [lo, hi) and ending by reach.
            start, end = lo - tier + 1, min(hi, reach - tier + 1)

            if tier in serving or start >= end:
                continue

            if await self.rows.rows(tier, start, end, limit=1) or await self.rows.quarantined(
                tier, start, end, limit=1
            ):
                raise exc.validation(
                    f"No tier of series {self.spec.name!r} serves a {width}s step over this "
                    "whole range: its older part is held only by a tier whose step does not "
                    "divide it. Use a step that is a multiple of that tier's step.",
                    code=SERIES_STEP_UNSERVED_CODE,
                    details={"step": width, "tier_steps": [t for t in self.spec.tiers if t]},
                )

    # ....................... #

    def _unreadable(self, tier: int, at: int, error: CoreException) -> CoreException:
        # Compaction opens only the rows it has not rolled past yet; `reencrypt` opens them all.
        return exc.internal(
            f"A row of series {self.spec.name!r} does not open. Run the admin port's reencrypt "
            "to move it into the quarantine.",
            code=SERIES_ROW_UNREADABLE_CODE,
            details={"tier": tier, "at": at, "reason": error.code},
        )

    # ....................... #

    def _fold(
        self,
        opened: list[tuple[int, int, bytes]],
        select: Callable[[str], str | None],
        width: int,
        fold: "_Fold",
    ) -> "_Fold":
        for tier, at, payload in opened:
            bucket = at - at % width
            parts: dict[str, Summary] = {}

            try:
                lost = self._fold_row(tier, payload, parts)

            except CoreException as error:
                raise self._unreadable(tier, at, error) from None

            fold.missing[bucket] = fold.missing.get(bucket, 0) + lost

            for key, part in parts.items():
                if key not in fold.names:
                    fold.names[key] = select(key)

                if (name := fold.names[key]) is None:
                    continue

                if (current := fold.acc.get((name, bucket))) is None:
                    fold.acc[name, bucket] = part

                else:
                    current.merge(part)

        return fold

    # ....................... #

    def _buckets(self, fold: "_Fold") -> dict[str, list[Bucket]]:
        out: dict[str, list[Bucket]] = {}

        for (name, bucket), summary in sorted(fold.acc.items(), key=lambda item: item[0][1]):
            out.setdefault(name, []).append(
                _bucket(bucket, summary, self.spec.quantiles, fold.missing.get(bucket, 0))
            )

        return out

    # ....................... #

    def _check_payload(self, tier: int, payload: bytes) -> None:
        """Decode an opened row as its tier holds it; ``validation`` when it does not."""

        if tier == CANARY_TIER:
            decode_canary(payload)

        else:
            self._fold_row(tier, payload, {})

    # ....................... #

    async def reencrypt(self, *, chunk_size: int = 500) -> SeriesReencryptReport:
        if chunk_size < 1:
            raise exc.validation("reencrypt chunk_size must be at least 1")

        await self._ready()

        outcomes: Counter[str] = Counter()
        quarantined: dict[int, int] = {}

        # Every row is opened and decoded, sealed or not, so this is also the sweep that moves
        # aside a row compaction will never open again: the coarsest tier's, or one whose move
        # failed after its rollup was stored. Only a sealed series rewrites what it opened.
        for tier in (CANARY_TIER, *self.spec.tiers):
            after = -_FOREVER

            while batch := await self.rows.rows(tier, after, _FOREVER, limit=chunk_size):
                for at, blob in batch:
                    outcomes[await self._reseal(tier, at, blob, quarantined)] += 1

                after = batch[-1][0] + 1

        return SeriesReencryptReport(
            rewritten=outcomes["rewritten"],
            skipped_missing=outcomes["skipped"],
            quarantined=sum(quarantined.values()),
        )

    # ....................... #

    async def _reseal(
        self,
        tier: int,
        at: int,
        blob: bytes,
        quarantined: dict[int, int],
    ) -> Literal["rewritten", "skipped", "kept"]:
        """Open one row; move it aside when it does not open, else seal it anew if sealed.

        Each change is made under the lock, and only while the row still holds the blob opened
        here: a compaction in between may have moved it already, or a new round taken its
        second.
        """

        try:
            payload = await self._codec.open(tier, at, blob)
            self._check_payload(tier, payload)

        except CoreException as error:
            if not unopenable(error):
                raise

            async with self.rows.state.lock:
                if await self.rows.get(tier, at) == blob:
                    await self._quarantine(tier, at, error, quarantined)

                    if tier == CANARY_TIER:
                        self.rows.state.forget()  # the next call probes, and sets the store aside

            return "kept"

        if not self.spec.seals:
            return "kept"

        sealed = await self._codec.seal(tier, at, payload)

        async with self.rows.state.lock:
            if await self.rows.get(tier, at) != blob or not await self.rows.replace(
                tier, at, sealed
            ):
                return "skipped"

        return "rewritten"


# ....................... #


@attrs.define(slots=True, kw_only=True)
class _Fold:
    """A read's running fold: per selected name and step, and the losses per step."""

    names: dict[str, str | None] = attrs.field(factory=dict)
    """Each key seen, with the name ``select`` gave it."""

    acc: dict[tuple[str, int], Summary] = attrs.field(factory=dict)
    missing: dict[int, int] = attrs.field(factory=dict)
