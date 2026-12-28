"""Seeded state-machine test for transport evidence rollback across overlapping actors.

A failed transaction must undo only its own evidence writes, keeping writes recorded outside
it and by other actors.  This fuzzes the real operations on two threads (each with its own
transaction stack) against a small commit-aware write-chain model of what evidence must
remain: target facts, source keys, and the ledger record.
"""

from __future__ import annotations

import contextlib
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import timedelta
from unittest.mock import MagicMock

import hypothesis.strategies as st
from hypothesis import example, given, settings

from forze.application.contracts.crypto import (
    CryptoPolicy,
    CryptoPurpose,
    CryptoRequirement,
    CryptoScope,
    SuiteId,
)
from forze.application.contracts.transport import (
    TlsFloor,
    TransportEvidence,
    TransportLeg,
    TransportPolicy,
)
from forze.application.contracts.transport import evidence as evidence_module
from forze.application.integrations.crypto import InMemoryCryptoEvidenceLedger

# ----------------------- #

TTL = timedelta(minutes=15)
TARGET = "forze_meilisearch:demo"
ORIGIN = ("db.internal.example", 5432)
OBSERVE_ORIGIN = ("db.internal.example", 1)
LEG = TransportLeg(
    target=TARGET,
    kind="database",
    host="db.internal.example",
    port=5432,
    channel="tcp",
    encrypted=True,
    verifies_chain=True,
    verifies_hostname=True,
    min_tls=TlsFloor.TLS1_2,
    stack="python-ssl",
    policy_context=False,
    accepts_context=False,
)
TENANT_LEG = TransportLeg(
    target=TARGET,
    kind="database",
    host="db.internal.example",
    port=5432,
    channel="tcp",
    encrypted=True,
    verifies_chain=True,
    verifies_hostname=True,
    min_tls=TlsFloor.TLS1_2,
    stack="rustls",
    policy_context=False,
    accepts_context=False,
)
TLS = MagicMock(
    version=lambda: "TLSv1.3",
    session_reused=False,
    group=lambda: "X25519MLKEM768",
)
OBSERVED_OUTCOME = ("passed", "x25519mlkem768", frozenset({"not_enforced"}))
KEX = CryptoRequirement(
    id="transport.kex",
    purpose=CryptoPurpose.TRANSPORT,
    permitted_suites=frozenset({SuiteId("x25519mlkem768")}),
)

OPS = (
    "begin",
    "commit",
    "fail",
    "admit:x",
    "admit:y",
    "tenant:x",
    "tenant:y",
    "observe:x",
    "observe:y",
    "forget:x",
    "forget:y",
    "forget_admitted:x",
    "forget_admitted:y",
)
STEPS = tuple(f"{actor}:{op}" for actor in ("a", "b") for op in OPS)
SEQUENCE = st.lists(st.sampled_from(STEPS), min_size=1, max_size=12)

_MISSING = object()


# ----------------------- #
# Small model of the D20 commit-aware write-chain journal


@dataclass
class _Facts:
    generation: int
    scope: CryptoScope
    implementation: str
    routed: bool


@dataclass
class _Record:
    value: object
    generation: int | None
    owners: list[int]
    state: str
    kind: str
    derived: bool = False


@dataclass
class _Model:
    facts: list[_Record] = field(default_factory=list[_Record])
    sources: dict[tuple[object, ...], list[_Record]] = field(
        default_factory=dict[tuple[object, ...], list[_Record]]
    )
    stacks: dict[str, list[int]] = field(default_factory=lambda: {"a": [], "b": []})
    next_generation: int = 0
    next_txn: int = 0

    def _records(self) -> list[_Record]:
        records = list(self.facts)
        for chain in self.sources.values():
            records.extend(chain)
        return records

    def _resolve_sources(self, generation: int) -> dict[tuple[object, ...], bool]:
        live: dict[tuple[object, ...], bool] = {}
        for key, chain in self.sources.items():
            for record in reversed(chain):
                if record.state == "aborted":
                    continue
                if record.generation != generation or record.value is _MISSING:
                    break
                live[key] = bool(record.value)
                break
        return live

    def live(self) -> tuple[_Facts | None, dict[tuple[object, ...], bool]]:
        # D20 source-derived existence: the newest facts generation with any live source.
        # Facts journal only target creations; an aborted creation can still carry live
        # sources and a committed drop never masks an older generation.
        for record in reversed(self.facts):
            if record.value is _MISSING:
                continue
            facts = record.value
            keys = self._resolve_sources(facts.generation)  # type: ignore[union-attr]
            if keys:
                return facts, keys  # type: ignore[return-value]
        return None, {}

    def _promote(self, generation: int | None) -> None:
        if generation is None:
            return
        for record in reversed(self.facts):
            if record.generation == generation and record.value is not _MISSING:
                record.state = "committed"
                record.owners = []
                return

    def _append(
        self,
        kind: str,
        chain: list[_Record],
        value: object,
        generation: int | None,
        actor: str,
        *,
        derived: bool = False,
    ) -> _Record:
        stack = self.stacks[actor]
        record = _Record(
            value=value,
            generation=generation,
            owners=list(stack),
            state="active" if stack else "committed",
            kind=kind,
            derived=derived,
        )
        chain.append(record)
        if kind == "source" and not derived and record.state == "committed":
            self._promote(generation)
        return record

    def begin(self, actor: str) -> None:
        self.stacks[actor].append(self.next_txn)
        self.next_txn += 1

    def commit(self, actor: str) -> None:
        stack = self.stacks[actor]
        if not stack:
            return
        txn = stack.pop()
        promoted: list[int | None] = []

        for record in self._records():
            if record.state != "active" or txn not in record.owners:
                continue
            record.owners = [owner for owner in record.owners if owner != txn]
            if stack:
                continue
            if not record.owners:
                record.state = "committed"
                if record.kind == "source" and not record.derived:
                    promoted.append(record.generation)

        for generation in promoted:
            self._promote(generation)

    def fail(self, actor: str) -> None:
        stack = self.stacks[actor]
        if not stack:
            return
        txn = stack.pop()
        for record in self._records():
            if record.state == "active" and txn in record.owners:
                record.state = "aborted"
                record.owners = []

    def admitted(self, actor: str, label: str, *, tenant: bool) -> None:
        facts, keys = self.live()
        if facts is None:
            generation = self.next_generation
            self.next_generation += 1
            facts = _Facts(
                generation=generation,
                scope=CryptoScope.TENANT_STORAGE if tenant else CryptoScope.DEPLOYMENT,
                implementation="rustls" if tenant else "python-ssl",
                routed=tenant,
            )
            self._append("target", self.facts, facts, generation, actor)

        if not tenant and facts.routed:
            return

        key = (label, "leg", ORIGIN)
        if key in keys:
            return
        self._append("source", self.sources.setdefault(key, []), False, facts.generation, actor)

    def observe(self, actor: str, owner: str) -> None:
        facts, _ = self.live()
        if facts is None:
            return
        key = (owner, "connection", OBSERVE_ORIGIN, OBSERVED_OUTCOME)
        self._append("source", self.sources.setdefault(key, []), False, facts.generation, actor)

    def forget(self, actor: str, owner: str) -> None:
        facts, keys = self.live()
        if facts is None:
            return
        dropped = sorted((key for key in keys if key[0] == owner), key=repr)
        if not dropped:
            return
        for key in dropped:
            self._append(
                "source", self.sources.setdefault(key, []), _MISSING, facts.generation, actor
            )

    def forget_admitted(self, actor: str, owner: str) -> None:
        facts, keys = self.live()
        if facts is None:
            return
        if facts.routed:
            dropped = sorted((key for key in keys if key[0] == owner), key=repr)
            if not dropped:
                return
            for key in dropped:
                self._append(
                    "source", self.sources.setdefault(key, []), _MISSING, facts.generation, actor
                )
            return
        dropped = sorted((key for key in keys if key[0] == owner and key[1] == "leg"), key=repr)
        retained = sorted(
            (
                key
                for key, was_retained in keys.items()
                if key[0] == owner and key[1] == "connection" and not was_retained
            ),
            key=repr,
        )
        if not dropped and not retained:
            return
        for key in dropped:
            self._append(
                "source", self.sources.setdefault(key, []), _MISSING, facts.generation, actor
            )
        for key in retained:
            self._append("source", self.sources.setdefault(key, []), True, facts.generation, actor)


# ----------------------- #


class _Actor:
    def __init__(self, pool: ThreadPoolExecutor) -> None:
        self.pool = pool
        self.txns: list[object] = []

    def run(self, call: object, *args: object, **kwargs: object) -> object:
        return self.pool.submit(call, *args, **kwargs).result()  # type: ignore[arg-type]

    def begin(self, evidence: TransportEvidence) -> None:
        txn = evidence.transaction()
        self.run(txn.__enter__)
        self.txns.append(txn)

    def commit(self) -> None:
        txn = self.txns.pop()
        self.run(txn.__exit__, None, None, None)  # type: ignore[union-attr]

    def fail(self) -> None:
        txn = self.txns.pop()

        def exit_failed() -> None:
            with contextlib.suppress(RuntimeError):
                txn.__exit__(RuntimeError, RuntimeError("failed"), None)  # type: ignore[union-attr]

        self.run(exit_failed)


def _new_evidence() -> TransportEvidence:
    policy = CryptoPolicy(
        name="demo/1",
        requirements=(KEX,),
        mode="report",
        evidence_ttl=TTL,
    )
    return TransportEvidence(
        ledger=InMemoryCryptoEvidenceLedger(ttl=TTL),
        policy=policy,
    )


def _actual(
    evidence: TransportEvidence,
) -> tuple[tuple[CryptoScope, str, bool] | None, dict[tuple[object, ...], bool]]:
    target = evidence._targets.get(TARGET)
    if target is None:
        return None, {}
    return (target.scope, target.implementation, target.routed), {
        key: source.retained for key, source in target.sources.items()
    }


def _actual_ledger(evidence: TransportEvidence) -> bool:
    return bool(evidence.ledger.current(TARGET, CryptoPurpose.TRANSPORT))


def _record_violations(
    expected: tuple[_Facts | None, dict[tuple[object, ...], bool]],
    actual: tuple[tuple[CryptoScope, str, bool] | None, dict[tuple[object, ...], bool]],
    ledger_mismatch: str | None,
    sequence: tuple[str, ...],
    found: dict[str, tuple[int, tuple[str, ...], str]],
) -> None:
    exp_facts, exp_keys = expected
    act_facts, act_keys = actual
    violations: dict[str, str] = {}

    if exp_facts is None and (act_facts is not None or act_keys):
        violations["unexpected_target"] = (
            f"actual_facts={act_facts} actual_keys={sorted(act_keys, key=repr)}"
        )
    elif exp_facts is not None and act_facts is None:
        kinds = "+".join(sorted({str(key[1]) for key in exp_keys}))
        violations[f"target_lost[{kinds}]"] = (
            f"expected_keys={sorted(exp_keys, key=repr)} actual=absent"
        )
    elif exp_facts is not None and act_facts is not None:
        exp_tuple = (exp_facts.scope, exp_facts.implementation, exp_facts.routed)
        if act_facts != exp_tuple:
            violations["facts_mismatch"] = f"expected={exp_tuple} actual={act_facts}"
        missing = set(exp_keys) - set(act_keys)
        extra = set(act_keys) - set(exp_keys)
        if missing:
            violations["missing_sources"] = (
                f"missing={sorted(missing, key=repr)} actual={sorted(act_keys, key=repr)}"
            )
        if extra:
            violations["extra_sources"] = (
                f"extra={sorted(extra, key=repr)} expected={sorted(exp_keys, key=repr)}"
            )
        retained = {
            key: (exp_keys[key], act_keys[key])
            for key in set(exp_keys) & set(act_keys)
            if exp_keys[key] != act_keys[key]
        }
        if retained:
            violations["retained_mismatch"] = f"changed={sorted(retained.items(), key=repr)}"

    if ledger_mismatch is not None:
        violations["ledger_mismatch"] = ledger_mismatch

    for kind, detail in violations.items():
        key = (len(sequence), sequence)
        current = found.get(kind)
        if current is None or key < (current[0], current[1]):
            found[kind] = (len(sequence), sequence, detail)


def _execute(
    sequence: tuple[str, ...],
    model: _Model,
    actors: dict[str, _Actor],
    evidence: TransportEvidence,
    found: dict[str, tuple[int, tuple[str, ...], str]],
) -> None:
    for step in sequence:
        actor_name, op = step.split(":", 1)
        actor = actors[actor_name]

        if op == "begin":
            actor.begin(evidence)
            model.begin(actor_name)
        elif op == "commit":
            if actor.txns:
                actor.commit()
                model.commit(actor_name)
        elif op == "fail":
            if actor.txns:
                actor.fail()
                model.fail(actor_name)
        elif op.startswith(("admit:", "tenant:")):
            label = op.split(":", 1)[1]
            tenant = op.startswith("tenant:")
            leg = TENANT_LEG if tenant else LEG
            if tenant:
                actor.run(evidence.admitted, leg, TransportPolicy(), tenant=label)
            else:
                actor.run(evidence.admitted, leg, TransportPolicy(), owner=label)
            model.admitted(actor_name, label, tenant=tenant)
        elif op.startswith("observe:"):
            owner = op.split(":", 1)[1]
            actor.run(evidence.observe, TARGET, owner, OBSERVE_ORIGIN, TLS)
            model.observe(actor_name, owner)
        elif op.startswith("forget_admitted:"):
            owner = op.split(":", 1)[1]
            actor.run(evidence.forget_admitted, owner)
            model.forget_admitted(actor_name, owner)
        elif op.startswith("forget:"):
            owner = op.split(":", 1)[1]
            actor.run(evidence.forget, owner)
            model.forget(actor_name, owner)
        else:  # pragma: no cover - strategy only yields known steps
            raise AssertionError(f"unknown step {step!r}")

    exp_facts, exp_keys = model.live()
    actual_facts, actual_keys = _actual(evidence)
    all_closed = not any(actor.txns for actor in actors.values())
    ledger_mismatch: str | None = None

    if all_closed:
        ledger_present = _actual_ledger(evidence)
        expected_present = exp_facts is not None and bool(exp_keys)
        if ledger_present != expected_present:
            ledger_mismatch = f"expected_present={expected_present} ledger_present={ledger_present}"

    _record_violations(
        (exp_facts, exp_keys),
        (actual_facts, actual_keys),
        ledger_mismatch,
        sequence,
        found,
    )

    # Close any transaction left open, so the next example starts on clean threads.
    for actor_name in ("a", "b"):
        actor = actors[actor_name]
        while actor.txns:
            actor.fail()
            model.fail(actor_name)


def test_transport_evidence_rollback_state_machine() -> None:
    found: dict[str, tuple[int, tuple[str, ...], str]] = {}
    executed = 0
    pool_a = ThreadPoolExecutor(max_workers=1, thread_name_prefix="sm-evidence-a")
    pool_b = ThreadPoolExecutor(max_workers=1, thread_name_prefix="sm-evidence-b")

    def check(sequence: tuple[str, ...]) -> None:
        nonlocal executed
        executed += 1
        evidence = _new_evidence()
        actors = {"a": _Actor(pool_a), "b": _Actor(pool_b)}
        _execute(sequence, _Model(), actors, evidence, found)

    @given(sequence=SEQUENCE)
    @settings(
        max_examples=2000,
        deadline=None,
        database=None,
        derandomize=True,
        print_blob=False,
    )
    @example(
        (
            "a:begin",
            "b:tenant:x",
            "b:begin",
            "a:forget:x",
            "b:tenant:y",
            "a:fail",
            "b:fail",
        )
    )  # #1290 order 1: two overlapping failed transactions
    @example(
        (
            "b:admit:x",
            "b:observe:y",
            "a:begin",
            "a:forget:y",
            "b:forget:x",
            "a:fail",
        )
    )  # #1290 order 2: failed transaction while another client closes
    def run(sequence: tuple[str, ...]) -> None:
        check(sequence)

    old_logger = evidence_module.logger
    evidence_module.logger = MagicMock()
    try:
        run()
    finally:
        evidence_module.logger = old_logger
        pool_a.shutdown(wait=True)
        pool_b.shutdown(wait=True)

    assert not found, f"state-machine violations after {executed} sequences:\n" + "\n".join(
        f"{kind} (len={length}) {sequence!r}: {detail}"
        for kind, (length, sequence, detail) in sorted(found.items())
    )
