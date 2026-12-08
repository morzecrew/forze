"""Census: every encrypting decoder in ``src/`` is handed its source's gate.

Two rules, read from the code rather than from a list a new decoder could miss:

- every call to a callable that takes a ``PlaintextGate`` (``accept``) passes ``accept=``, so
  no decoder in the repository falls back to the inert default;
- every module that tells ciphertext from plaintext (``is_envelope``, ``is_chunked_envelope``,
  ``is_encrypted_payload``, ``looks_encrypted_body``) either consults a gate or is listed in
  :data:`_NOT_A_DECODER` with the reason it needs no gate, or is not gated yet.
"""

from __future__ import annotations

import ast
from functools import cache
from pathlib import Path
from typing import Final

# ----------------------- #

_SRC: Final = Path(__file__).resolve().parents[6] / "src"

_RECOGNIZERS: Final = frozenset(
    {"is_envelope", "is_chunked_envelope", "is_encrypted_payload", "looks_encrypted_body"}
)

_NOT_A_DECODER: Final[dict[str, str]] = {
    "forze/base/crypto/envelope.py": "defines the recognizers",
    "forze/application/integrations/crypto/census.py": "classifies what a read returned",
    "forze/application/integrations/series/engine.py": (
        "sealed series are reject-only: every row of a sealed store is opened, and a row that "
        "does not open is quarantined"
    ),
    "forze/application/integrations/queue/codec.py": (
        "a transport codec: it passes a wrapper through to the consumer, which decrypts it"
    ),
    "forze_kafka/adapters/codecs.py": (
        "a transport codec: it passes a wrapper through to the consumer, which decrypts it"
    ),
    "forze_redis/adapters/codecs.py": (
        "a transport codec: it passes a wrapper through to the consumer, which decrypts it"
    ),
    "forze_inngest/execution/registration.py": (
        "not gated yet: the receive side cannot tell which event specs seal, so a gate would "
        "refuse, under reject, events whose spec never sealed"
    ),
}

_GATE_USES: Final = frozenset({"accept", "plaintext_gate", "PlaintextGate"})


@cache
def _modules() -> tuple[tuple[str, ast.Module], ...]:
    return tuple(
        (path.relative_to(_SRC).as_posix(), ast.parse(path.read_text(encoding="utf-8")))
        for path in sorted(_SRC.rglob("*.py"))
    )


def _called(node: ast.Call) -> str | None:
    func = node.func

    if isinstance(func, ast.Subscript):  # DocumentCache[R](...)
        func = func.value

    if isinstance(func, ast.Name):
        return func.id

    return func.attr if isinstance(func, ast.Attribute) else None


@cache
def _takes_a_gate() -> frozenset[str]:
    """Names of the classes with an ``accept: PlaintextGate`` field, their subclasses, and the
    functions with an ``accept`` parameter of that type."""

    takers: set[str] = set()
    bases: dict[str, set[str]] = {}

    for _, tree in _modules():
        for node in ast.walk(tree):
            if isinstance(node, ast.ClassDef):
                bases[node.name] = {ast.unparse(b).split("[")[0] for b in node.bases}

                if any(
                    isinstance(item, ast.AnnAssign)
                    and isinstance(item.target, ast.Name)
                    and item.target.id == "accept"
                    and "PlaintextGate" in ast.unparse(item.annotation)
                    for item in node.body
                ):
                    takers.add(node.name)

            elif isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
                arguments = [*node.args.args, *node.args.kwonlyargs]

                if any(
                    a.arg == "accept"
                    and a.annotation is not None
                    and "PlaintextGate" in ast.unparse(a.annotation)
                    for a in arguments
                ):
                    takers.add(node.name)

    grew = True

    while grew:
        grew = False

        for name, parents in bases.items():
            if name not in takers and parents & takers:
                takers.add(name)
                grew = True

    return frozenset(takers)


def _passes_its_gate(call: ast.Call) -> bool:
    # A ``**`` expansion (``arg=None``) does not show that ``accept`` is among its keys.
    return any(k.arg == "accept" for k in call.keywords)


# ....................... #


def test_a_double_star_expansion_does_not_count_as_passing_the_gate() -> None:
    named, spread = (
        ast.parse(f"decode(raw, {keywords})", mode="eval").body
        for keywords in ("accept=gate", "**options")
    )

    assert isinstance(named, ast.Call) and _passes_its_gate(named)
    assert isinstance(spread, ast.Call) and not _passes_its_gate(spread)


def test_the_census_reads_the_decoders_it_is_about() -> None:
    takers = _takes_a_gate()

    # Anchors, so a rule that matches nothing cannot pass for one that holds.
    assert {
        "decrypt_payload",
        "decrypt_consumed_payload",
        "decrypt_outbox_payload",
        "EncryptingModelCodec",
        "DocumentCache",
        "SearchResultSnapshot",
        "ObjectStorageAdapter",
        "S3StorageAdapter",
        "EncryptingIdempotencyPort",
        "PostgresDurableRunStore",
        "MongoRotatingCredentialStore",
        "MockRotatingCredentialStore",
    } <= takers


def test_every_call_to_a_decoder_passes_its_gate() -> None:
    takers = _takes_a_gate()
    missing = [
        f"{path}:{node.lineno} {name}"
        for path, tree in _modules()
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and (name := _called(node)) in takers
        and not _passes_its_gate(node)
    ]

    assert missing == []


def test_every_module_that_recognizes_ciphertext_consults_a_gate() -> None:
    ungated = []

    for path, tree in _modules():
        names = {
            n.id if isinstance(n, ast.Name) else n.attr
            for n in ast.walk(tree)
            if isinstance(n, ast.Name | ast.Attribute)
        }
        recognizes = any(
            isinstance(n, ast.Call) and _called(n) in _RECOGNIZERS for n in ast.walk(tree)
        )

        if recognizes and not names & _GATE_USES and path not in _NOT_A_DECODER:
            ungated.append(path)

    assert ungated == []


def test_the_list_of_modules_that_are_not_decoders_holds_no_stale_entry() -> None:
    recognizing = {
        path
        for path, tree in _modules()
        if any(isinstance(n, ast.Call) and _called(n) in _RECOGNIZERS for n in ast.walk(tree))
    }

    assert set(_NOT_A_DECODER) <= recognizing
