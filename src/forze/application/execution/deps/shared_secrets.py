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
    """

    holders: defaultdict[bytes, set[tuple[str, str]]] = defaultdict(set)

    for use in secret_uses:
        holders[use.secret].add((use.component, use.purpose))

    others: defaultdict[str, set[str]] = defaultdict(set)

    for group in holders.values():
        for component, purpose in group:
            others[component].update(
                other
                for other, other_purpose in group
                if other != component and other_purpose != purpose
            )

    expanded: list[CryptoEvidence] = []

    for record in evidence:
        extra = others.get(record.component)

        if not extra or "shared_with" not in record.parameters:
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
