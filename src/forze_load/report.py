"""JSON lines output, and the comparison of two runs.

A run file is one JSON object per line: a ``meta`` record, one ``step`` row per step (or one
``window`` row per window of a soak), and a ``summary``. It holds counts, latencies and outcome classes only, never bodies, headers,
tokens or ids.
"""

from __future__ import annotations

import json
import math
from collections import Counter
from collections.abc import Mapping, Sequence
from pathlib import Path
from types import TracebackType
from typing import IO, Any, Self

import attrs

from forze.base.exceptions import exc

from .stats import ERROR_OUTCOMES

# ----------------------- #

SCHEMA = 1
"""Version of the run file's shape, recorded in its ``meta`` line."""

_LOWER_IS_WORSE = frozenset({"goodput"})
_STORE_METRICS: dict[str, str] = {
    "statements": "statements_per_call",
    "db_ms": "db_ms_per_call",
    "wal_kb": "wal_kb_per_1k_calls",
}
"""The store's numbers ``compare`` reads, by the name ``--fail-on`` gives each."""

_METRICS: tuple[str, ...] = ("goodput", "p50", "p95", "p99", *_STORE_METRICS)
_PERCENTILES: tuple[str, ...] = ("p50", "p95", "p99")
_META_IGNORED = frozenset({"kind", "schema", "started_at"})
_FLAGS: tuple[str, ...] = ("warm", "cut_short")
_FITTED = frozenset({"flagged", "steady", "sparse", "at_capacity"})
_META_LABELS: dict[str, str] = {
    "forze_load": "forze_load version",
    "client.cpus": "client cores",
    "client.python": "client Python",
    "client.loop": "client event loop",
    "plan.principals": "principal weights",
    "plan.mixes": "principal mixes",
}


# ....................... #


class RunWriter:
    """Writes a run's records as JSON lines, flushing each, or nothing for a ``None`` path."""

    def __init__(self, path: str | Path | None) -> None:
        self._path = Path(path) if path is not None else None
        self._file: IO[str] | None = None

    def __enter__(self) -> Self:
        if self._path is not None:
            self._file = self._path.open("w", encoding="utf-8")

        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        if self._file is not None:
            self._file.close()

    def write(self, record: Mapping[str, Any]) -> None:
        """Append one record as a line."""

        if self._file is not None:
            self._file.write(json.dumps(record, separators=(",", ":")) + "\n")
            self._file.flush()


# ....................... #


@attrs.frozen
class RunFile:
    """A run file read back: its meta record, rows and summary (``None`` if interrupted)."""

    meta: dict[str, Any]
    rows: list[dict[str, Any]]
    summary: dict[str, Any] | None


def read_run(path: str | Path) -> RunFile:
    """Read a run file written by :func:`forze_load.run`.

    :raises CoreException: ``configuration`` (``load_run_file_invalid``) — the file cannot
        be read, a line is not a JSON object, there is no ``meta`` line, the schema is one
        this version does not read, or a step row lacks its key, goodput or latency.
    """

    try:
        lines = Path(path).read_text(encoding="utf-8").splitlines()
        records = [json.loads(line) for line in lines if line.strip()]

    except (OSError, ValueError) as error:
        raise _invalid(f"{path} cannot be read as a run file ({type(error).__name__})") from error

    if not all(isinstance(record, dict) for record in records):
        raise _invalid(f"{path} has a line that is not a JSON object")

    if not records or records[0].get("kind") != "meta":
        raise _invalid(f"{path} is not a run file")

    meta = records[0]

    if meta.get("schema") != SCHEMA:
        raise exc.configuration(
            f"{path} has schema {meta.get('schema')}, this version reads {SCHEMA}",
            code="load_run_file_invalid",
        )

    if not _is_plan(meta.get("plan", {})):
        raise _invalid(f"{path} has a meta plan whose weights or mixes are not objects")

    rows = [record for record in records if record.get("kind") in ("step", "window")]

    if not all(_is_step(row) for row in rows):
        raise _invalid(
            f"{path} has a row without a numeric key, goodput or latency, or with a "
            f"{' or '.join(_FLAGS)} that is not true or false"
        )

    summary = next((record for record in records if record.get("kind") == "summary"), None)

    return RunFile(meta=meta, rows=rows, summary=summary)


def _is_number(value: Any) -> bool:
    # Python's JSON reader accepts NaN and Infinity; either would make a threshold never fail.
    return isinstance(value, int | float) and not isinstance(value, bool) and math.isfinite(value)


def _is_step(row: Mapping[str, Any]) -> bool:
    """A step row ``compare`` can read: a finite key and goodput, and the compared percentiles
    present, each a finite number or null (a percentile with no answered call). The flags
    ``compare`` branches on must be booleans when present: a string ``"false"`` is truthy,
    and would drop a window from the gate without a word."""

    key = row.get("window", row.get("workers", row.get("rate")))
    ms = row.get("ms")

    return (
        _is_number(key)
        and _is_number(row.get("goodput_rps"))
        and isinstance(ms, dict)
        and all(name in ms for name in _PERCENTILES)
        and all(value is None or _is_number(value) for value in ms.values())
        and all(isinstance(row.get(flag, False), bool) for flag in _FLAGS)
        and _is_store(row.get("store", {}))
    )


def _is_store(store: Any) -> bool:
    return isinstance(store, dict) and all(
        store.get(name) is None or _is_number(store.get(name)) for name in _STORE_METRICS.values()
    )


def _is_plan(plan: Any) -> bool:
    return isinstance(plan, dict) and all(
        isinstance(plan.get(key, {}), dict) for key in ("principals", "mixes")
    )


def _invalid(summary: str) -> Exception:
    return exc.configuration(summary, code="load_run_file_invalid")


# ....................... #


@attrs.frozen
class Comparison:
    """Two runs side by side: a line per matched step, warnings, and threshold failures."""

    lines: list[str]
    warnings: list[str]
    failures: list[str]


def parse_fail_on(spec: str) -> dict[str, float]:
    """Parse ``"p95:15%,goodput:10%"`` into ``{"p95": 0.15, "goodput": 0.10}``.

    :raises CoreException: ``configuration`` (``load_fail_on_invalid``) — an unknown metric
        or a threshold that is not a positive percentage.
    """

    thresholds: dict[str, float] = {}

    for part in (item.strip() for item in spec.split(",")):
        metric, _, value = part.partition(":")

        try:
            share = float(value.strip().removesuffix("%")) / 100.0

        except ValueError:
            share = 0.0

        # `nan > limit` is always false: a nan threshold would never fail anything.
        if metric not in _METRICS or not (math.isfinite(share) and share > 0):
            raise exc.configuration(
                f"--fail-on takes metric:percent with a metric in {list(_METRICS)}, got {part!r}",
                code="load_fail_on_invalid",
            )

        thresholds[metric] = share

    return thresholds


def compare_runs(
    base: RunFile,
    head: RunFile,
    *,
    fail_on: Mapping[str, float] | None = None,
) -> Comparison:
    """Compare *head* against *base*, step by step.

    Rows are matched by worker count or rate, a soak's by window. Goodput is worse when it
    falls, latency and the store's numbers per call when they rise; the store's are printed
    when either run read a store, and a gate on one fails a step either run did not measure
    it in, or that rose from zero. Without *fail_on* nothing fails: load runs vary far more
    than micro-benchmarks, so a default threshold would make a gate flaky. A step that a
    stop cut short in either run (``cut_short``) is reported with a warning and never gated:
    its window was shorter. Nor is a soak's warm-up window (``warm``).

    :raises CoreException: ``configuration`` (``load_compare_empty``) — *fail_on* is given
        and no whole step appears in both runs.
    """

    # Another host, runtime or mix is another measurement, not a regression: say which.
    warnings = [
        f"runs differ in {_META_LABELS.get(name, name.replace('.', ' '))}: comparing anyway"
        for name in _meta_differences(base.meta, head.meta)
    ]
    base_rows, head_rows = _keyed(base.rows), _keyed(head.rows)
    lines: list[str] = []
    failures: list[str] = []
    gated = 0

    for key in [k for k in base_rows if k in head_rows]:
        cells: list[str] = []
        label = _label(key)
        short = [
            run
            for run, rows in (("base", base_rows), ("head", head_rows))
            if rows[key].get("cut_short")
        ]
        warm = any(rows[key].get("warm") for rows in (base_rows, head_rows))

        if short:
            warnings.append(f"{label}: cut short in {' and '.join(short)}, not gated")

        elif warm:
            warnings.append(f"{label}: warm-up, not gated")

        else:
            gated += 1

        stored = any("store" in rows[key] for rows in (base_rows, head_rows))

        for metric in _METRICS:
            limit = (fail_on or {}).get(metric)

            # Runs that read no store print no store numbers, unless the gate asks for one.
            if metric in _STORE_METRICS and not stored and limit is None:
                continue

            old, new = _metric(base_rows[key], metric), _metric(head_rows[key], metric)
            change = _change(old, new, metric)
            cells.append(f"{metric} {_fmt(old)} -> {_fmt(new)}{_fmt_change(change)}")

            if limit is None or short or warm:
                continue

            # A store number is a count, not a noisy sample: a gate on one that either run
            # did not measure has checked nothing, so it fails rather than passes.
            if metric in _STORE_METRICS and (old is None or new is None):
                absent = " and ".join(
                    run for run, value in (("base", old), ("head", new)) if value is None
                )
                failures.append(f"{label}: {metric} not measured in {absent}")

            # A latency the head run lost (no call answered) is not "unchanged": it fails.
            elif old is not None and new is None:
                failures.append(f"{label}: {metric} has no value in head (base {_fmt(old)})")

            # No share of zero exists to compare: database work where there was none fails.
            elif metric in _STORE_METRICS and old == 0 and new is not None and new > 0:
                failures.append(f"{label}: {metric} rose from 0 to {_fmt(new)}")

            elif change is not None and change > limit:
                failures.append(f"{label}: {metric} worse by {change:.1%} (limit {limit:.0%})")

        lines.append(f"{label}: " + ", ".join(cells))

    missing = sorted(set(base_rows) ^ set(head_rows))
    warnings.extend(f"{_label(key)}: only in one run" for key in missing)

    # A gate that compared nothing must not pass: a run stopped before its first step writes
    # only its meta line, and a step cut short is never gated.
    if fail_on and not gated:
        raise exc.configuration(
            "--fail-on needs at least one whole step present in both runs, and none matched",
            code="load_compare_empty",
        )

    if not lines:
        warnings.append("no step matched between the runs: nothing was compared")

    return Comparison(lines=lines, warnings=warnings, failures=failures)


# ....................... #


def _meta_differences(base: Mapping[str, Any], head: Mapping[str, Any]) -> list[str]:
    """Every meta field the two runs disagree on but ``started_at``, nested one level."""

    names: list[str] = []

    for key in [*base, *(k for k in head if k not in base)]:
        if key in _META_IGNORED:
            continue

        old, new = base.get(key), head.get(key)

        if isinstance(old, dict) and isinstance(new, dict):
            names.extend(
                f"{key}.{sub}"
                for sub in [*old, *(k for k in new if k not in old)]
                if old.get(sub) != new.get(sub)
            )

        elif old != new:
            names.append(key)

    return names


type _StepKey = tuple[str, float, int]


def _step(row: Mapping[str, Any]) -> tuple[str, float]:
    """A step's key as a number, so ``rate=50`` and ``rate=50.0`` are one step."""

    # `read_run` keeps only rows that carry one of the three.
    kind = next(name for name in ("window", "workers", "rate") if name in row)

    return kind, float(row[kind])


def _keyed(rows: Sequence[Mapping[str, Any]]) -> dict[_StepKey, Mapping[str, Any]]:
    """Rows by step and occurrence: a ramp that repeats a step compares each by position."""

    seen: Counter[tuple[str, float]] = Counter()
    keyed: dict[_StepKey, Mapping[str, Any]] = {}

    for row in rows:
        step = _step(row)
        seen[step] += 1
        keyed[(*step, seen[step])] = row

    return keyed


def _label(key: _StepKey) -> str:
    kind, value, occurrence = key
    label = f"{kind}={value:g}"

    if occurrence == 1:
        return label

    return f"{label} ({ {2: '2nd', 3: '3rd'}.get(occurrence, f'{occurrence}th') })"


def _row_key(row: Mapping[str, Any]) -> str:
    kind, value = _step(row)

    return f"{kind}={value:g}"


def _metric(row: Mapping[str, Any], metric: str) -> float | None:
    if metric in _STORE_METRICS:
        value = row.get("store", {}).get(_STORE_METRICS[metric])

    else:
        value = row["goodput_rps"] if metric == "goodput" else row["ms"].get(metric)

    return None if value is None else float(value)


def _change(old: float | None, new: float | None, metric: str) -> float | None:
    """How much worse *new* is than *old*, as a share; negative is better."""

    if old is None or new is None or old == 0:
        return None

    worse = (old - new) if metric in _LOWER_IS_WORSE else (new - old)

    return worse / old


def _fmt(value: float | None) -> str:
    return "-" if value is None else f"{value:g}"


def _fmt_change(change: float | None) -> str:
    return "" if change is None else f" ({'worse' if change > 0 else 'better'} {abs(change):.1%})"


def summarize(rows: Sequence[Mapping[str, Any]], summary: Mapping[str, Any]) -> list[str]:
    """Human-readable lines for a run, one per step and one for the summary."""

    lines = [
        f"{_row_key(row)}: goodput {row['goodput_rps']}/s, p95 {_fmt(row['ms']['p95'])} ms, "
        f"p99 {_fmt(row['ms']['p99'])} ms, errors "
        f"{sum(row['outcomes'].get(name, 0) for name in ERROR_OUTCOMES)}"
        + (", client saturated" if row["client"]["saturated"] else "")
        + (", misconfigured" if row["misconfigured"] else "")
        + _store_line(row.get("store"))
        for row in rows
    ]
    if "drift" in summary:
        drift = summary["drift"]
        flagged = drift["flagged"]
        lines.append(f"drift: {', '.join(flagged) if flagged else 'none flagged'}")
        client = _evaluated("client", drift["client"])

        # "none flagged" must not read as "all clear" when nothing could be fitted.
        if not client.endswith(" fitted"):
            lines.append(client)

        lines.append(
            _evaluated("server", drift["server"])
            if drift["server"] is not None
            else "server drift: not evaluated (no metrics route)"
        )

    else:
        knee = summary.get("knee")
        note = summary.get("note")
        lines.append(
            f"knee: {knee if knee is not None else 'none'}" + (f" ({note})" if note else "")
        )

    if summary.get("stopped"):
        lines.append(f"stopped: {summary['stopped']}")

    return lines


def _store_line(store: Mapping[str, Any] | None) -> str:
    """The store's part of a row's line: per-call statements and database time."""

    if store is None:
        return ""

    if "error" in store:
        return f", store not read ({store['error']})"

    return (
        f", {_fmt(store.get('statements_per_call'))} statements/call, "
        f"db {_fmt(store.get('db_ms_per_call'))} ms/call"
    )


def _evaluated(side: str, fits: Mapping[str, Mapping[str, Any]]) -> str:
    """How many of *side*'s series were fitted, and why the others were not."""

    left_out = Counter(fit["status"] for fit in fits.values() if fit["status"] not in _FITTED)
    fitted = len(fits) - sum(left_out.values())
    reasons = ", ".join(f"{count} {status}" for status, count in sorted(left_out.items()))

    if fitted:
        return f"{side} drift: {fitted} series fitted" + (
            f", not fitted: {reasons}" if reasons else ""
        )

    return f"{side} drift: not evaluated, " + (
        f"no series could be fitted ({reasons})" if reasons else "no series scraped"
    )
