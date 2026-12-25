"""Shared-purpose secret refusal, declared once for the runtime and the wiring preflight."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable

import attrs

from forze.application.contracts.crypto import (
    CryptoAssessment,
    CryptoEvidence,
    CryptoPolicy,
    CryptoScope,
    CryptoSecretUse,
)

from ..posture import ProductionPosture

# ----------------------- #

SHARED_REUSE_CODE = "core.crypto.shared_secret_reused"
"""Code on the refusal for a secret shared across purposes."""


def with_cross_module_secret_sharing(
    evidence: Iterable[CryptoEvidence],
    secret_uses: Iterable[CryptoSecretUse],
) -> tuple[CryptoEvidence, ...]:
    """Expand each record's ``shared_with`` with the components of other modules that use
    one of its secrets for a different purpose.

    Secrets are compared by :attr:`CryptoSecretUse.secret` across every module and
    provider of the registry. Two uses of one secret with the same ``purpose`` may share it
    across modules; different purposes may not. Only records that already carry a
    ``shared_with`` parameter take part; a record with none reports no observable sharing.
    A use tied to a record by :attr:`CryptoSecretUse.evidence` only expands that record, so
    another record for the same component keeps its own secret's sharing. An unbound use
    falls back to the component's one record, or pairs with its records in order when the
    counts match.
    """

    evidence = tuple(evidence)
    uses = tuple(secret_uses)
    holders: defaultdict[bytes, set[tuple[str, str]]] = defaultdict(set)

    for use in uses:
        holders[use.secret].add((use.component, use.purpose))

    by_evidence: defaultdict[int, list[CryptoSecretUse]] = defaultdict(list)
    by_component: defaultdict[str, list[CryptoSecretUse]] = defaultdict(list)
    evidence_ids = {id(record) for record in evidence}

    for use in uses:
        if use.evidence is not None and id(use.evidence) in evidence_ids:
            by_evidence[id(use.evidence)].append(use)
        else:
            by_component[use.component].append(use)

    records_by_component: defaultdict[str, list[CryptoEvidence]] = defaultdict(list)

    for record in evidence:
        records_by_component[record.component].append(record)

    fallback_uses: defaultdict[int, list[CryptoSecretUse]] = defaultdict(list)

    for component, component_uses in by_component.items():
        records = [
            record
            for record in records_by_component.get(component, ())
            if id(record) not in by_evidence and "shared_with" in record.parameters
        ]

        if len(records) == 1:
            fallback_uses[id(records[0])].extend(component_uses)
        elif len(records) == len(component_uses):
            for record, use in zip(records, component_uses, strict=True):
                fallback_uses[id(record)].append(use)

    expanded: list[CryptoEvidence] = []

    for record in evidence:
        record_uses = by_evidence.get(id(record)) or fallback_uses.get(id(record))

        if not record_uses or "shared_with" not in record.parameters:
            expanded.append(record)
            continue

        extra = {
            other
            for use in record_uses
            for other, other_purpose in holders[use.secret]
            if other != use.component and other_purpose != use.purpose
        }

        if not extra:
            expanded.append(record)
            continue

        current = str(record.parameters.get("shared_with", "none"))
        names = set() if current == "none" else set(current.split(","))
        merged = names | extra

        if merged == names:
            expanded.append(record)
            continue

        expanded.append(
            attrs.evolve(
                record,
                parameters={**record.parameters, "shared_with": ",".join(sorted(merged))},
            )
        )

    return tuple(expanded)


def _shared_record_judged(
    record: CryptoEvidence,
    policy: CryptoPolicy,
    assessment: CryptoAssessment,
    exempted: frozenset[str],
) -> bool:
    """Whether an enforcing requirement asking ``shared_with: none`` judges and rejects *record*."""

    requirements = {requirement.id: requirement for requirement in policy.requirements}

    return any(
        finding.component == record.component
        and finding.status in ("fail", "unknown")
        and (requirement := requirements.get(finding.requirement)) is not None
        and requirement.purpose == record.purpose
        and (
            requirement.scope is None or record.scope in (requirement.scope, CryptoScope.DEPLOYMENT)
        )
        and f"crypto:{finding.requirement}:{record.component}" not in exempted
        and requirement.required_parameters.get("shared_with") == "none"
        for finding in assessment.findings
    )


def shared_crypto_secret_reuse(
    assessment: CryptoAssessment | None,
    raw_policy: object,
    posture: ProductionPosture | None,
) -> tuple[tuple[str, str], ...]:
    """The ``(component, others)`` pairs whose secret is shared across purposes and refused.

    A record is delegated only when an enforcing policy judges and rejects it for
    ``shared_with: none`` and a production posture will enforce that finding. Every other
    shared record is refused. Both the runtime (which raises) and the wiring preflight
    (which reports findings) read this same declaration check.
    """

    if assessment is None:
        return ()

    delegate = (
        raw_policy
        if isinstance(raw_policy, CryptoPolicy)
        and raw_policy.mode == "enforce"
        and posture is not None
        and posture.is_production
        else None
    )
    exempted = (
        frozenset(entry.target for entry in posture.exempt) if posture is not None else frozenset()
    )

    return tuple(
        sorted(
            {
                (record.component, str(record.parameters["shared_with"]))
                for record in assessment.evidence
                if record.parameters.get("shared_with") not in (None, "none")
                and not (
                    delegate is not None
                    and _shared_record_judged(record, delegate, assessment, exempted)
                )
            }
        )
    )
