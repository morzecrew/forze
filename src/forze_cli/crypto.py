"""``forze crypto``: what a composed application's crypto is, read from its composition.

``inventory`` prints one JSON document: a record per component that reports crypto evidence,
and with ``--specs`` a record per sealed field set and per spec whose whole payload its backend
may seal, each with its purpose, suite, evidence level and the findings of the registered crypto
policy. It reads what the deps registry's freeze collected, opens no connection, and never
judges: findings are data, not the exit code.

Its schema is an allowlist. No field holds a secret, a key id, ciphertext or a tenant id that
forze holds; a static route name is printed as the application wrote it. Evidence nothing
reports reads ``unknown``, never a pass.

Exit codes follow ``forze schema``:

* ``0``: printed;
* ``2``: a usage error: ``--json`` missing, or a ``--retention`` file refused;
* ``78``: a configuration error: ``--deps`` or ``--specs`` does not load, the registry does not
  freeze or carries no crypto assessment, or a value to print looks like ciphertext;
* ``1``: an internal error.
"""

from __future__ import annotations

import json
import logging
import re
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final

import typer

from forze._logging import ForzeLogger
from forze._version import __version__
from forze_cli.crypto_epoch import epoch_app
from forze_cli.loader import loading
from forze_cli.schema import (
    EXIT_CONFIG,
    EXIT_USAGE,
    _fail,  # pyright: ignore[reportPrivateUsage]
    _load,  # pyright: ignore[reportPrivateUsage]
    _load_specs,  # pyright: ignore[reportPrivateUsage]
)

if TYPE_CHECKING:
    from forze.application.contracts.crypto import (
        CryptoAssessment,
        CryptoEvidence,
        CryptoPurpose,
    )
    from forze.application.contracts.inventory import FrozenSpecRegistry
    from forze.application.execution import FrozenDepsRegistry
    from forze.application.execution.deps import FrozenDeps

# ----------------------- #

FORMAT: Final = "forze.crypto.inventory/v1"

_UNKNOWN: Final = "unknown"

_SEALED_BY_BACKEND: Final = frozenset(
    {"document", "counter", "storage", "outbox", "queue", "stream", "pubsub", "idempotency"}
)
"""Planes whose whole payload a backend may seal by its configuration or by default (SQLite seals
every document and counter row), which no spec or evidence carries."""

_RETENTION: Final = re.compile(r"[1-9][0-9]{0,3}[dwmy]")

_DEPS_HELP: Final = (
    "The application's DepsRegistry or FrozenDepsRegistry, or a zero-argument callable "
    "returning one, as 'module:attribute'. A DepsRegistry is frozen first."
)

_SPECS_HELP: Final = (
    "The application's SpecRegistry or FrozenSpecRegistry, or a zero-argument callable "
    "returning one, as 'module:attribute'. Adds a record per sealed field set, and one per "
    "spec whose whole payload its backend may seal."
)

_RETENTION_HELP: Final = (
    "A JSON file mapping a surface the inventory lists to a retention: a duration such as "
    "'90d', '12w', '18m' or '7y', or 'indefinite'."
)

crypto_app = typer.Typer(
    no_args_is_help=True,
    help=(
        "What a composed application's crypto is: the suites, key backends, purposes and "
        "evidence its deps registry reports, read from the composition alone; and its "
        "persisted security floor."
    ),
)
crypto_app.add_typer(epoch_app, name="epoch")

# ....................... #


@contextmanager
def _registry_logs_dropped() -> Iterator[None]:
    """Drop the deps registry's log records while the composition loads and freezes.

    A crypto finding's log line names its component before the ciphertext refusal has seen it,
    and every finding is in the printed inventory anyway. The filter is removed on exit, so
    nothing outlives the call."""

    registry_logger = logging.getLogger(ForzeLogger.APPLICATION)

    def dropped(record: logging.LogRecord) -> bool:
        return False

    registry_logger.addFilter(dropped)

    try:
        yield

    finally:
        registry_logger.removeFilter(dropped)


def _frozen(ref: str) -> tuple[FrozenDepsRegistry, CryptoAssessment]:
    from forze.application.execution import DepsRegistry, FrozenDepsRegistry

    with _registry_logs_dropped():
        obj = _load(ref, "--deps", lambda o: isinstance(o, DepsRegistry | FrozenDepsRegistry))

        # Freezing builds the modules and asks providers for their evidence: the application's
        # code, reported as a load failure is.
        if isinstance(obj, DepsRegistry):
            with loading(f"Cannot freeze --deps {ref!r}", EXIT_CONFIG, ref=ref):
                obj = obj.freeze()

    if not isinstance(obj, FrozenDepsRegistry):
        _fail(
            f"--deps {ref!r} is not a DepsRegistry or a FrozenDepsRegistry, nor a "
            "zero-argument callable returning one.",
            EXIT_CONFIG,
        )

    if obj.crypto_assessment is None:
        _fail(
            f"--deps {ref!r} carries no crypto assessment, as a registry built by hand does. "
            "Point at the DepsRegistry, or at one frozen with DepsRegistry.freeze().",
            EXIT_CONFIG,
        )

    return obj, obj.crypto_assessment


# ....................... #


def _instant(moment: Any) -> str:
    from datetime import UTC

    return moment.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _record(
    surface: str,
    purpose: CryptoPurpose | str,
    evidence: CryptoEvidence | None,
    findings: list[dict[str, str]],
    *,
    fields: list[str] | None = None,
    record_bound: bool | None = None,
) -> dict[str, Any]:
    """One record, built field by field: nothing reaches the output that is not named here."""

    from forze.base.crypto import SUITE_CATALOGUE

    suite = None

    if evidence is not None:
        suite = evidence.negotiated_suite or evidence.configured_suite

    descriptor = SUITE_CATALOGUE.get(suite) if suite else None

    return {
        "surface": surface,
        "purpose": str(purpose),
        "suite": suite or _UNKNOWN,
        "provider_namespace": _UNKNOWN if evidence is None else evidence.implementation,
        "key_count": _UNKNOWN,
        "evidence": _UNKNOWN if evidence is None else str(evidence.level),
        "limitations": None if evidence is None else sorted(evidence.limitations),
        "synthetic": None if evidence is None else evidence.synthetic,
        "leakage": _UNKNOWN if descriptor is None else sorted(map(str, descriptor.leakage)),
        "observed_suites": (
            dict(sorted(evidence.observed_suites.items()))
            if evidence is not None and evidence.observed_suites
            else None
        ),
        "evidence_expires_at": (
            _instant(evidence.expires_at)
            if evidence is not None and evidence.expires_at is not None
            else None
        ),
        "fields": fields,
        "record_bound": record_bound,
        "findings": findings,
        "retention": None,
    }


# ....................... #


def _sealed_sets(label: str, spec: Any) -> Iterator[tuple[str, Any]]:
    """Each field-encryption policy *spec* declares, with the surface it seals: the spec's
    own, and a graph's per node or edge kind, named with its category, since a node kind and an
    edge kind may share a name."""

    from forze.application.contracts.crypto import FieldEncryption

    for surface, owner in (
        (label, spec),
        *((f"{label}/node/{kind.name}", kind) for kind in getattr(spec, "nodes", ())),
        *((f"{label}/edge/{kind.name}", kind) for kind in getattr(spec, "edges", ())),
    ):
        policy = getattr(owner, "encryption", None)

        if isinstance(policy, FieldEncryption) and not policy.is_empty:
            yield surface, policy


def _serving_keys(spec: Any, plane: Any) -> frozenset[str]:
    """The names of the ports that take *spec* itself, and so serve its field sets: its plane's,
    narrowed on the search plane to the ports of the spec's own type. A result-snapshot store
    sits on that plane too, but it keeps a search's ordered ids and serves no field."""

    from forze.application.contracts.inventory import PLANE_DEP_KEYS, SpecPlane
    from forze.application.contracts.search import (
        FederatedSearchQueryDepKey,
        FederatedSearchSpec,
        HubSearchQueryDepKey,
        HubSearchSpec,
        SearchCommandDepKey,
        SearchManagementDepKey,
        SearchQueryDepKey,
        SearchSpec,
    )

    if plane is not SpecPlane.SEARCH:
        return PLANE_DEP_KEYS[plane]

    by_type = (
        (SearchSpec, (SearchQueryDepKey, SearchCommandDepKey, SearchManagementDepKey)),
        (HubSearchSpec, (HubSearchQueryDepKey,)),
        (FederatedSearchSpec, (FederatedSearchQueryDepKey,)),
    )

    return next(
        (frozenset(k.name for k in keys) for kind, keys in by_type if isinstance(spec, kind)),
        frozenset(),
    )


def _served(deps: FrozenDeps, entry: Any) -> bool:
    """Whether *deps* would resolve a port that takes *entry*'s spec under the spec's name: a
    provider registered for that route, or for every route, as the runtime resolves it."""

    from forze.application.contracts.deps import DepKey

    return any(
        deps.resolvable(DepKey[Any](name), route=entry.name)
        for name in _serving_keys(entry.spec, entry.plane)
    )


def _inventory(
    frozen: FrozenDepsRegistry,
    assessment: CryptoAssessment,
    specs: FrozenSpecRegistry | None,
) -> dict[str, Any]:
    from forze.application.contracts.crypto import (
        CryptoPolicy,
        CryptoPolicyDepKey,
        CryptoPurpose,
        DeterministicCipherDepKey,
        KeyringDepKey,
        PlaintextAcceptance,
        PlaintextAcceptanceDepKey,
    )

    acceptance = (
        frozen.store.get_provider(PlaintextAcceptanceDepKey)
        if frozen.store.exists(PlaintextAcceptanceDepKey)
        else None
    )
    if not isinstance(acceptance, PlaintextAcceptance):
        acceptance = None

    allowances = () if acceptance is None else acceptance.allow

    policy = (
        frozen.store.get_provider(CryptoPolicyDepKey)
        if frozen.store.exists(CryptoPolicyDepKey)
        else None
    )

    if not isinstance(policy, CryptoPolicy):
        policy = None

    purpose_of = {r.id: r.purpose for r in policy.requirements} if policy else {}
    evidence = assessment.evidence
    deps = frozen.resolve()

    def findings(component: str, purpose: CryptoPurpose | str) -> list[dict[str, str]]:
        return [
            {"requirement": f.requirement, "status": f.status, "reason": f.reason}
            for f in assessment.findings
            if f.component == component and purpose_of.get(f.requirement) == purpose
        ]

    records = [
        _record(e.component, e.purpose, e, findings(e.component, e.purpose)) for e in evidence
    ]
    # Each sealed field set reports through the component that seals it: randomized fields
    # through the keyring's whole-value format, searchable ones through the deterministic cipher.
    # Only where the registry serves the spec: a catalogued spec nothing serves seals nothing.
    sealers = (
        (CryptoPurpose.AEAD_STORAGE, "encrypted", f"{KeyringDepKey.name}/fzev1"),
        (CryptoPurpose.DETERMINISTIC, "searchable", DeterministicCipherDepKey.name),
    )

    for entry in () if specs is None else specs.entries:
        label = entry.ref.label()
        sealed = list(_sealed_sets(label, entry.spec))
        reporting = evidence if sealed and _served(deps, entry) else ()

        if entry.plane.value in _SEALED_BY_BACKEND:
            records.append(_record(label, CryptoPurpose.AEAD_STORAGE, None, []))

        for surface, policy_fields in sealed:
            for purpose, attribute, sealer in sealers:
                names: frozenset[str] = getattr(policy_fields, attribute)

                if not names:
                    continue

                bound = purpose is CryptoPurpose.AEAD_STORAGE and policy_fields.binds_record_id
                served: list[CryptoEvidence | None] = [
                    e for e in reporting if e.component == sealer and e.purpose == purpose
                ]

                for record in served or [None]:
                    records.append(
                        _record(
                            surface,
                            purpose,
                            record,
                            [] if record is None else findings(sealer, purpose),
                            fields=sorted(names),
                            record_bound=bound,
                        )
                    )

    # Identical records collapse: a key backend beside the keyring holding it reports twice.
    unique = {json.dumps(r, sort_keys=True): r for r in records}

    return {
        "format": FORMAT,
        "forze_version": __version__,
        "policy": None if policy is None else {"name": policy.name, "mode": policy.mode},
        # Each source's mode: this default, except where an allowance under ``exceptions`` names it.
        "plaintext": None if acceptance is None else {"default": acceptance.default},
        # The whole record breaks a tie, so registration order never changes the output.
        "records": sorted(
            unique.values(),
            key=lambda r: (
                r["surface"],
                r["purpose"],
                r["fields"] or [],
                json.dumps(r, sort_keys=True),
            ),
        ),
        "findings": [
            {"requirement": f.requirement, "status": f.status, "reason": f.reason}
            for f in assessment.findings
            if f.component is None
        ],
        "exceptions": [
            {
                "kind": "legacy_suites",
                "target": r.id,
                "expires_at": _instant(r.legacy_allowed_until),
            }
            for r in (policy.requirements if policy else ())
            if r.legacy_suites
        ]
        + [
            {
                "kind": "legacy_plaintext",
                "target": allowance.source,
                "expires_at": _instant(allowance.until),
            }
            for allowance in allowances
        ],
        "posture_findings": sorted(
            (
                {"target": f.target, "exemptable": f.exemptable}
                for f in frozen.posture_findings
                if f.source == "crypto"
            ),
            key=lambda f: f["target"],
        ),
    }


# ....................... #


def _merge_retention(path: Path, records: list[dict[str, Any]]) -> None:
    """Merge *path*'s retentions into *records* by surface, refusing the file before any
    value could reach the output or an error: an entry is named by its position only, since a
    key could be shaped like ciphertext, and no value is ever echoed."""

    try:
        retention = json.loads(path.read_text(encoding="utf-8"))

    except (OSError, UnicodeDecodeError, ValueError, RecursionError):
        _fail(f"--retention {str(path)!r} is not a readable JSON file.", EXIT_USAGE)

    if not isinstance(retention, dict):
        _fail("--retention must hold a JSON object from surface to retention.", EXIT_USAGE)

    listed = {record["surface"] for record in records}

    for position, (surface, value) in enumerate(retention.items(), 1):  # pyright: ignore[reportUnknownVariableType, reportUnknownArgumentType]
        if surface not in listed:
            _fail(
                f"--retention entry {position} names no surface the inventory lists.",
                EXIT_USAGE,
            )

        if value != "indefinite" and not (isinstance(value, str) and _RETENTION.fullmatch(value)):
            _fail(
                f"--retention entry {position} is not a duration such as '7y', or 'indefinite'.",
                EXIT_USAGE,
            )

    for record in records:
        record["retention"] = retention.get(record["surface"])  # pyright: ignore[reportUnknownMemberType]


def _ciphertext_markers() -> tuple[str, ...]:
    from forze.application.contracts.crypto import ENCRYPTED_PAYLOAD_KEY
    from forze.base.crypto import ENVELOPE_B64_PREFIX

    return ("FZEv", "FZEc", ENCRYPTED_PAYLOAD_KEY, ENVELOPE_B64_PREFIX)


def _ciphertext_at(value: Any, at: str, markers: tuple[str, ...]) -> str | None:
    """Where in *value* the first string carrying a ciphertext marker is, keys included, or
    ``None``. A key that carries one is named by its position, so the path never echoes it."""

    if isinstance(value, str):
        return at if any(marker in value for marker in markers) else None

    items: Iterable[tuple[str, Any]] = ()

    if isinstance(value, dict):
        for index, key in enumerate(value, 1):  # pyright: ignore[reportUnknownVariableType, reportUnknownArgumentType]
            if _ciphertext_at(key, at, markers) is not None:
                return f"{at}, key {index}"

        items = ((f"{at}.{key}", item) for key, item in value.items())  # pyright: ignore[reportUnknownVariableType]

    elif isinstance(value, list):
        items = ((f"{at}[{index}]", item) for index, item in enumerate(value))  # pyright: ignore[reportUnknownVariableType, reportUnknownArgumentType]

    return next(
        (found for path, item in items if (found := _ciphertext_at(item, path, markers))),
        None,
    )


# ....................... #


@crypto_app.command("inventory")
def inventory_command(
    deps: str = typer.Option(..., "--deps", metavar="MODULE:ATTR", help=_DEPS_HELP),
    specs: str | None = typer.Option(None, "--specs", metavar="MODULE:ATTR", help=_SPECS_HELP),
    retention: Path | None = typer.Option(
        None, "--retention", metavar="FILE", help=_RETENTION_HELP
    ),
    as_json: bool = typer.Option(False, "--json", help="Print the inventory as JSON."),
) -> None:
    """Print the crypto inventory of one composed application.

    Reads the composition only: no network call, no connection. Findings are data in the
    output, never the exit code.
    """

    from forze.application.contracts.inventory import SpecRegistry

    if not as_json:
        _fail("Pass --json: JSON is the only format the inventory prints.", EXIT_USAGE)

    frozen, assessment = _frozen(deps)
    loaded = _load_specs(specs)
    catalogue = loaded.freeze() if isinstance(loaded, SpecRegistry) else loaded
    document = _inventory(frozen, assessment, catalogue)

    if retention is not None:
        _merge_retention(retention, document["records"])

    if (at := _ciphertext_at(document, "inventory", _ciphertext_markers())) is not None:
        _fail(
            f"Refusing to print the inventory: {at} looks like ciphertext. Rename what the "
            "composition names there.",
            EXIT_CONFIG,
        )

    typer.echo(json.dumps(document, indent=2))
