"""Re-key retirement rows in place for provider identities that gained a scope.

The one shipped caller is the Yandex Cloud folder-scope migration: old rows carry
``key_id=<name>`` and must become ``key_id=yc:{folder_id}:{name}``. Folder assignment is
operator input (the row and the provider cannot supply it), so this module takes explicit
mappings and never calls a provider.
"""

import json
import zlib
from collections import defaultdict
from collections.abc import Mapping
from typing import Final

import attrs

from .records import CryptoMigrationRecord, MigrationRecordStore

# ----------------------- #

_CHECKSUM_EXCLUDED: Final[set[str]] = {"rev", "last_update_at"}
_PRESERVED_EXCLUDED: Final[set[str]] = _CHECKSUM_EXCLUDED | {"key_id"}
"""Document bookkeeping fields excluded so dry-run predicts the applied report."""


@attrs.define(slots=True, frozen=True, kw_only=True)
class RekeyConflict:
    """One reason the migration refuses to touch the store."""

    row_id: str | None
    key_id: str | None
    reason: str


@attrs.define(slots=True, frozen=True, kw_only=True)
class RekeyReport:
    """The before/after accounting of one rekey invocation."""

    scanned: int
    matched: int
    rekeyed: int
    skipped: int
    conflicts: tuple[RekeyConflict, ...]
    per_source_key_id: dict[str, int]
    per_target_key_id: dict[str, int]
    checksum_before: str
    checksum_after: str
    preserved_checksum_before: str
    preserved_checksum_after: str

    def as_dict(self) -> dict[str, object]:
        """Plain mapping for operator logging."""

        return {
            "scanned": self.scanned,
            "matched": self.matched,
            "rekeyed": self.rekeyed,
            "skipped": self.skipped,
            "conflicts": [
                {"row_id": item.row_id, "key_id": item.key_id, "reason": item.reason}
                for item in self.conflicts
            ],
            "per_source_key_id": dict(self.per_source_key_id),
            "per_target_key_id": dict(self.per_target_key_id),
            "checksum_before": self.checksum_before,
            "checksum_after": self.checksum_after,
            "preserved_checksum_before": self.preserved_checksum_before,
            "preserved_checksum_after": self.preserved_checksum_after,
        }

    def __str__(self) -> str:
        return str(self.as_dict())

    @property
    def converged(self) -> int:
        """Rows already at a declared final target (same as ``skipped``)."""

        return self.skipped


# ----------------------- #


def _checksum(rows: list[CryptoMigrationRecord], *, include_key_id: bool) -> str:
    excluded = _CHECKSUM_EXCLUDED if include_key_id else _PRESERVED_EXCLUDED
    payload = [
        row.model_dump(mode="json", exclude=excluded)
        for row in sorted(rows, key=lambda item: str(item.id))
    ]
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return f"{zlib.crc32(encoded):08x}"


def _parse_yc_key_id(key_id: str | None) -> tuple[str, str] | None:
    if key_id is None or not key_id.startswith("yc:"):
        return None

    folder, separator, name = key_id[3:].partition(":")

    if not separator or not folder or not name:
        return None

    return folder, name


def _yc_folder(key_id: str | None) -> str | None:
    parsed = _parse_yc_key_id(key_id)
    return parsed[0] if parsed is not None else None


def _add_conflict(
    conflicts: list[RekeyConflict],
    *,
    row_id: str | None,
    key_id: str | None,
    reason: str,
) -> None:
    conflict = RekeyConflict(row_id=row_id, key_id=key_id, reason=reason)

    if conflict not in conflicts:
        conflicts.append(conflict)


def _validate_rule_graph(
    mapping: Mapping[str, str],
    overrides: Mapping[str, str],
    by_id: Mapping[str, CryptoMigrationRecord],
    conflicts: list[RekeyConflict],
) -> None:
    sources = {source for source in mapping if source}

    for old_key_id, new_key_id in sorted(mapping.items()):
        if not old_key_id or not new_key_id:
            _add_conflict(
                conflicts,
                row_id=None,
                key_id=old_key_id or None,
                reason="invalid_assignment",
            )
            continue

        if old_key_id == new_key_id:
            _add_conflict(
                conflicts,
                row_id=None,
                key_id=old_key_id,
                reason="identity_mapping",
            )
            continue

        if new_key_id in sources:
            _add_conflict(
                conflicts,
                row_id=None,
                key_id=old_key_id,
                reason="chained_mapping",
            )

    for row_id, new_key_id in sorted(overrides.items()):
        if not new_key_id:
            _add_conflict(
                conflicts,
                row_id=row_id,
                key_id=None,
                reason="invalid_assignment",
            )
        if row_id not in by_id:
            _add_conflict(
                conflicts,
                row_id=row_id,
                key_id=None,
                reason="unknown_row",
            )


def _qualify_row(
    row: CryptoMigrationRecord,
    *,
    allow_unbound: bool,
    conflicts: list[RekeyConflict],
) -> None:
    row_id = str(row.id)

    if row.key_instance is None:
        if not allow_unbound:
            _add_conflict(
                conflicts,
                row_id=row_id,
                key_id=row.key_id,
                reason="unbound_row_not_allowed",
            )
    elif not (row.key_instance.startswith("yc:") and len(row.key_instance) > 3):
        _add_conflict(
            conflicts,
            row_id=row_id,
            key_id=row.key_id,
            reason="ambiguous_provider_instance",
        )


def _yc_bound(row: CryptoMigrationRecord, *, allow_unbound: bool) -> bool:
    if row.key_instance is not None:
        return row.key_instance.startswith("yc:")
    return allow_unbound


def _classify_rows(
    rows: list[CryptoMigrationRecord],
    mapping: Mapping[str, str],
    overrides: Mapping[str, str],
    *,
    allow_unbound: bool,
    conflicts: list[RekeyConflict],
) -> tuple[
    list[tuple[CryptoMigrationRecord, str]],
    list[CryptoMigrationRecord],
    dict[str, str],
]:
    declared_targets = {target for target in mapping.values() if target} | set(overrides.values())
    plan: list[tuple[CryptoMigrationRecord, str]] = []
    converged: list[CryptoMigrationRecord] = []
    target_for_id: dict[str, str] = {}

    for row in rows:
        row_id = str(row.id)
        override_present = row_id in overrides
        target = (
            overrides[row_id]
            if override_present
            else (mapping.get(row.key_id) if row.key_id is not None else None)
        )
        selected = False

        if target is not None and target != row.key_id:
            plan.append((row, target))
            target_for_id[row_id] = target
            selected = True
        elif row.key_id in declared_targets:
            converged.append(row)
            selected = True
        else:
            parsed = _parse_yc_key_id(row.key_id)
            if parsed is None and _yc_bound(row, allow_unbound=allow_unbound):
                _add_conflict(
                    conflicts,
                    row_id=row_id,
                    key_id=row.key_id,
                    reason="unmapped_yc_row",
                )
            selected = parsed is not None

        if selected:
            _qualify_row(row, allow_unbound=allow_unbound, conflicts=conflicts)

    return plan, converged, target_for_id


def _check_duplicate_targets(
    mapping: Mapping[str, str],
    plan: list[tuple[CryptoMigrationRecord, str]],
    conflicts: list[RekeyConflict],
) -> None:
    target_sources: dict[str, set[str]] = defaultdict(set)

    for source_key_id, target in mapping.items():
        if target:
            target_sources[target].add(source_key_id)

    for row, target in plan:
        if target:
            target_sources[target].add(row.key_id or "")

    for _target, sources in sorted(target_sources.items()):
        if len(sources) > 1:
            for source in sorted(sources):
                _add_conflict(
                    conflicts,
                    row_id=None,
                    key_id=source,
                    reason="duplicate_mapping",
                )


def _expected_inventory(
    rows: list[CryptoMigrationRecord],
    mapping: Mapping[str, str],
    overrides: Mapping[str, str],
    expected: Mapping[str, int] | None,
    conflicts: list[RekeyConflict],
) -> None:
    if expected is None:
        return

    override_ids = set(overrides)
    counts = {
        source: sum(
            1 for row in rows if str(row.id) not in override_ids and row.key_id in {source, target}
        )
        for source, target in mapping.items()
    }

    for key_id in sorted(set(counts) | set(expected)):
        if counts.get(key_id, 0) != expected.get(key_id, 0):
            _add_conflict(
                conflicts,
                row_id=None,
                key_id=key_id or None,
                reason="count_mismatch",
            )


def _check_target_collisions(
    rows: list[CryptoMigrationRecord],
    plan: list[tuple[CryptoMigrationRecord, str]],
    conflicts: list[RekeyConflict],
) -> None:
    current_identities: dict[tuple[str, str | None], list[str]] = defaultdict(list)

    for row in rows:
        if row.key_id is not None:
            current_identities[(row.key_id, row.key_instance)].append(str(row.id))

    planned_targets: dict[tuple[str, str | None], list[str]] = defaultdict(list)

    for row, target in plan:
        row_id = str(row.id)
        planned_targets[(target, row.key_instance)].append(row_id)
        if any(
            other_id != row_id
            for other_id in current_identities.get((target, row.key_instance), [])
        ):
            _add_conflict(
                conflicts,
                row_id=row_id,
                key_id=target,
                reason="target_row_exists",
            )

    for (target, _), row_ids in planned_targets.items():
        if len(row_ids) > 1:
            for row_id in row_ids:
                _add_conflict(
                    conflicts,
                    row_id=row_id,
                    key_id=target,
                    reason="target_row_exists",
                )


def _collect_operator_folders(
    mapping: Mapping[str, str],
    overrides: Mapping[str, str],
    plan: list[tuple[CryptoMigrationRecord, str]],
    converged: list[CryptoMigrationRecord],
) -> set[str]:
    operator_folders: set[str] = set()

    for old_key_id, new_key_id in mapping.items():
        target_folder = _yc_folder(new_key_id)
        if target_folder is not None:
            operator_folders.add(target_folder)
        else:
            source_folder = _yc_folder(old_key_id)
            if source_folder is not None:
                operator_folders.add(source_folder)

    for new_key_id in overrides.values():
        target_folder = _yc_folder(new_key_id)
        if target_folder is not None:
            operator_folders.add(target_folder)

    for row, target in plan:
        if _yc_folder(target) is None:
            folder = _yc_folder(row.key_id)
            if folder is not None:
                operator_folders.add(folder)

    for row in converged:
        row_id = str(row.id)
        effective_target = (
            overrides[row_id]
            if row_id in overrides
            else (mapping.get(row.key_id) if row.key_id is not None else None)
        )
        if _yc_folder(effective_target) is None:
            folder = _yc_folder(row.key_id)
            if folder is not None:
                operator_folders.add(folder)

    return operator_folders


def _check_folder_scope(
    rows: list[CryptoMigrationRecord],
    operator_folders: set[str],
    conflicts: list[RekeyConflict],
) -> None:
    if len(operator_folders) > 1 and not any(
        item.reason == "duplicate_mapping" for item in conflicts
    ):
        _add_conflict(
            conflicts,
            row_id=None,
            key_id=None,
            reason="other_folder_scope",
        )

    for row in rows:
        parsed = _parse_yc_key_id(row.key_id)
        if parsed is not None and parsed[0] not in operator_folders:
            _add_conflict(
                conflicts,
                row_id=str(row.id),
                key_id=row.key_id,
                reason="other_folder_scope",
            )


def _is_reverse_shaped(
    mapping: Mapping[str, str],
    overrides: Mapping[str, str],
    by_id: Mapping[str, CryptoMigrationRecord],
) -> bool:
    for source, target in mapping.items():
        if _yc_folder(source) is not None and _yc_folder(target) is None:
            return True

    for row_id, target in overrides.items():
        row = by_id.get(row_id)
        if row is not None and _yc_folder(row.key_id) is not None and _yc_folder(target) is None:
            return True

    return False


def _check_reverse_coverage(
    rows: list[CryptoMigrationRecord],
    mapping: Mapping[str, str],
    overrides: Mapping[str, str],
    operator_folders: set[str],
    conflicts: list[RekeyConflict],
) -> None:
    for row in rows:
        folder = _yc_folder(row.key_id)
        if folder is None or folder not in operator_folders:
            continue
        row_id = str(row.id)
        target = overrides[row_id] if row_id in overrides else mapping.get(row.key_id or "")
        if target and _yc_folder(target) is None:
            continue
        _add_conflict(
            conflicts,
            row_id=row_id,
            key_id=row.key_id,
            reason="unmapped_scoped_row",
        )


async def rekey_retirement_rows(
    store: MigrationRecordStore,
    *,
    assignments: Mapping[str, str],
    row_assignments: Mapping[str, str] | None = None,
    dry_run: bool = True,
    allow_unbound: bool = False,
    expected: Mapping[str, int] | None = None,
) -> RekeyReport:
    """Rekey ``kind="retirement"`` rows in place by ``old key_id -> new key_id``.

    :param assignments: Explicit old ``key_id`` to new ``key_id`` mapping. Targets must be
        unique, so two folders can never collapse onto one old identity.
    :param row_assignments: Optional per-row override (``row id -> new key_id``) taking
        precedence over :paramref:`assignments`.
    :param dry_run: Report the plan without writing (the default).
    :param allow_unbound: Permit rows whose ``key_instance`` is ``None``; the caller
        asserts the store is YC-only. Bound rows must have a ``yc:<uuid>`` instance.
    :param expected: Optional expected inventory count per assignment source.
    :returns: Counts, conflicts, per-key counts, and before/after checksums. Any conflict
        refuses before the first write.
    """

    rows = await store.find_all_retirement_rows()
    by_id = {str(row.id): row for row in rows}
    overrides = dict(row_assignments or {})
    mapping = dict(assignments)
    conflicts: list[RekeyConflict] = []

    _validate_rule_graph(mapping, overrides, by_id, conflicts)
    plan, converged, target_for_id = _classify_rows(
        rows,
        mapping,
        overrides,
        allow_unbound=allow_unbound,
        conflicts=conflicts,
    )
    _check_duplicate_targets(mapping, plan, conflicts)
    _expected_inventory(rows, mapping, overrides, expected, conflicts)
    _check_target_collisions(rows, plan, conflicts)
    operator_folders = _collect_operator_folders(mapping, overrides, plan, converged)
    _check_folder_scope(rows, operator_folders, conflicts)
    if _is_reverse_shaped(mapping, overrides, by_id):
        _check_reverse_coverage(rows, mapping, overrides, operator_folders, conflicts)

    source_counts: dict[str, int] = defaultdict(int)
    target_counts: dict[str, int] = defaultdict(int)

    for row, target in plan:
        source_counts[row.key_id or ""] += 1
        target_counts[target] += 1

    skipped = len(converged)
    checksum_before = _checksum(rows, include_key_id=True)
    preserved_before = _checksum(rows, include_key_id=False)

    if conflicts:
        return RekeyReport(
            scanned=len(rows),
            matched=len(plan),
            rekeyed=0,
            skipped=skipped,
            conflicts=tuple(conflicts),
            per_source_key_id=dict(sorted(source_counts.items())),
            per_target_key_id=dict(sorted(target_counts.items())),
            checksum_before=checksum_before,
            checksum_after=checksum_before,
            preserved_checksum_before=preserved_before,
            preserved_checksum_after=preserved_before,
        )

    ordered_plan = sorted(plan, key=lambda item: str(item[0].id))

    if dry_run:
        planned_rows = [
            row.model_copy(update={"key_id": target_for_id[str(row.id)]})
            if str(row.id) in target_for_id
            else row
            for row in rows
        ]
        checksum_after = _checksum(planned_rows, include_key_id=True)
        preserved_after = _checksum(planned_rows, include_key_id=False)
    else:
        updated_by_id: dict[str, CryptoMigrationRecord] = {}

        for row, target in ordered_plan:
            updated = await store.rekey_retirement_row(
                row.id,
                expected_key_id=row.key_id,
                new_key_id=target,
            )
            updated_by_id[str(updated.id)] = updated

        applied_rows = [updated_by_id.get(str(row.id), row) for row in rows]
        checksum_after = _checksum(applied_rows, include_key_id=True)
        preserved_after = _checksum(applied_rows, include_key_id=False)

    return RekeyReport(
        scanned=len(rows),
        matched=len(plan),
        rekeyed=len(plan),
        skipped=skipped,
        conflicts=(),
        per_source_key_id=dict(sorted(source_counts.items())),
        per_target_key_id=dict(sorted(target_counts.items())),
        checksum_before=checksum_before,
        checksum_after=checksum_after,
        preserved_checksum_before=preserved_before,
        preserved_checksum_after=preserved_after,
    )
