"""Census: every keyring decrypt in ``src/`` names its scope.

A keyring decrypt opens only the keys of the scope it names: a tenant, or the deployment when
``tenant=None``. This AST check walks ``src/`` and fails when a scoped decrypt
(``decrypt(…, aad=…)``, ``ensure_unwrapped``, ``decrypt_stream``, ``open_chunked_stream``)
leaves the scope out, when a call names the deployment with a literal ``None`` outside the
modules that hold deployment data, or when a call opens with no scope at all outside the one
decoder that has none to give.
"""

from __future__ import annotations

import ast
from pathlib import Path

# ----------------------- #

_SRC = Path(__file__).resolve().parents[6] / "src"

_SCOPED = frozenset({"decrypt", "ensure_unwrapped", "decrypt_stream", "open_chunked_stream"})

_DEPLOYMENT_DATA: frozenset[str] = frozenset(
    {
        # Each seals under the deployment's key: no tenant is involved.
        "forze/application/integrations/series/codec.py",
        "forze_identity/authn/adapters/totp.py",
        "forze_sqlite/adapters/counters.py",
        "forze_sqlite/adapters/documents.py",
        "forze_sqlite/kernel/sealed.py",
    }
)

_NO_SCOPE: frozenset[str] = frozenset(
    {
        # A workflow worker decodes payloads with no ambient tenant to name.
        "forze_temporal/kernel/crypto.py",
    }
)

# Sites the census must find, so a broken walk cannot pass by finding nothing.
_EXPECTED: frozenset[str] = frozenset(
    {
        "forze/application/integrations/crypto/codec.py",
        "forze/application/integrations/crypto/payload.py",
        "forze/application/integrations/idempotency/encryption.py",
        "forze/application/integrations/search/snapshot.py",
        "forze/application/integrations/storage/adapter.py",
        *_DEPLOYMENT_DATA,
        *_NO_SCOPE,
    }
)


def _is_scoped_decrypt(call: ast.Call) -> bool:
    if not isinstance(call.func, ast.Attribute) or call.func.attr not in _SCOPED:
        return False

    if call.func.attr == "decrypt":  # the keyring's; a field cipher's decrypt takes no aad
        return any(kw.arg == "aad" for kw in call.keywords)

    return True


def _tenant(call: ast.Call) -> ast.expr | None:
    return next((kw.value for kw in call.keywords if kw.arg == "tenant"), None)


def _census() -> tuple[set[str], list[str]]:
    found: set[str] = set()
    findings: list[str] = []

    for path in sorted(_SRC.rglob("*.py")):
        rel = path.relative_to(_SRC).as_posix()

        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if not isinstance(node, ast.Call):
                continue

            where = f"{rel}:{node.lineno}"

            if isinstance(node.func, ast.Attribute) and node.func.attr == "decrypt_unscoped":
                found.add(rel)

                if rel not in _NO_SCOPE:
                    findings.append(f"{where}: decrypt_unscoped outside the unscoped decoder")

                continue

            if not _is_scoped_decrypt(node):
                continue

            found.add(rel)
            tenant = _tenant(node)
            deployment = isinstance(tenant, ast.Constant) and tenant.value is None

            if tenant is None and rel not in _NO_SCOPE:
                findings.append(f"{where}: {ast.unparse(node.func)} names no scope")

            elif deployment and rel not in _DEPLOYMENT_DATA:
                findings.append(f"{where}: tenant=None outside deployment data")

    return found, findings


# ....................... #


def test_every_keyring_decrypt_in_src_names_its_scope() -> None:
    found, findings = _census()

    assert not findings, "\n".join(findings)
    assert found >= _EXPECTED, sorted(_EXPECTED - found)
